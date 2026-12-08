#!/usr/bin/env python3
"""修复验收驱动器（仅 Python 标准库，宿主机 python3 即可运行）。

两条轮次：
  --round first         对“带跳号的旧库样例”刚启动的采集器做：
                        1) 旧库未送达单重报 -> 原回执号；
                        2) 全新单首次报送 -> 拿到库内未占用号码（不再 500）；
                        3) 24 路 Barrier 齐发同一张单 -> 所有响应同一回执号、
                           库内 tickets/receipts 各 1 行、receipt_issued 日志仅 1 条；
                        4) 网页所用 /api/drill/concurrent-same-ticket 端点同样全绿。
  --round post-restart  强制重启采集器之后：
                        1) 回放 first 轮留下的所有单号 -> 全部拿回原号；
                        2) 旧未送达单仍回原号；
                        3) 重启后的库上再做一次并发同单 + 一张新单，仍然唯一/不撞号。

结果写 <report-dir>/verify-fix-<ts>.json，并在终端打印检查计数；有失败退出码 1。
编排见 scripts/compose_verify.sh（Docker）与 scripts/native_verify_fix.sh（本机）。
"""
from __future__ import annotations

import argparse
import json
import random
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path


# ---------------- HTTP ----------------
def http(method: str, url: str, payload=None, timeout: float = 60.0):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode("utf-8", "replace")
            try:
                return r.status, json.loads(raw) if raw else {}
            except json.JSONDecodeError:
                return r.status, {"raw": raw}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", "replace")
        try:
            return e.code, json.loads(raw)
        except json.JSONDecodeError:
            return e.code, {"raw": raw}


def now_tag() -> str:
    return time.strftime("%Y%m%d-%H%M%S") + f"-{random.randint(1000, 9999)}"


def iso_now() -> str:
    return datetime.now(tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{int(time.time()*1000)%1000:03d}Z"


class Verifier:
    def __init__(self, args):
        self.args = args
        self.base = args.base_url.rstrip("/")
        self.data_dir = Path(args.data_dir) if args.data_dir else None
        self.report_dir = Path(args.report_dir)
        self.report_dir.mkdir(parents=True, exist_ok=True)
        self.state_path = Path(args.state_file) if args.state_file else (
            self.data_dir / "verify-state.json" if self.data_dir else Path("/tmp/verify-state.json"))
        self.ts = time.strftime("%Y%m%d-%H%M%S")
        self.checks: list[dict] = []
        self.evidence: dict = {"started_at": iso_now(), "base_url": self.base, "round": args.round}
        self.state: dict = {}

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": str(detail)[:600]})
        print(f"[check] {'PASS' if ok else 'FAIL'} - {name} :: {str(detail)[:300]}", flush=True)
        return bool(ok)

    # ---------------- 库 ground truth ----------------
    def db(self) -> sqlite3.Connection | None:
        if not self.data_dir:
            return None
        p = self.data_dir / "archive.db"
        if not p.exists():
            return None
        con = sqlite3.connect(str(p), timeout=15)
        con.execute("PRAGMA busy_timeout=15000")
        con.row_factory = sqlite3.Row
        return con

    def db_receipt(self, ticket_no: str) -> dict | None:
        con = self.db()
        if con is None:
            return None
        try:
            row = con.execute("SELECT * FROM receipts WHERE ticket_no=?", (ticket_no,)).fetchone()
            return dict(row) if row else None
        finally:
            con.close()

    def db_counts(self, ticket_no: str) -> dict:
        con = self.db()
        if con is None:
            return {"ticket_rows": None, "receipt_rows": None, "issuance_events": None,
                    "all_receipt_numbers": []}
        try:
            t = con.execute("SELECT COUNT(*) FROM tickets WHERE ticket_no=?", (ticket_no,)).fetchone()[0]
            r = con.execute("SELECT COUNT(*) FROM receipts WHERE ticket_no=?", (ticket_no,)).fetchone()[0]
            e = con.execute(
                "SELECT COUNT(*) FROM drill_events WHERE kind='receipt_issued' AND instr(detail, ?)>0",
                (f"ticket={ticket_no}",)).fetchone()[0]
            nums = [row[0] for row in con.execute("SELECT receipt_no FROM receipts").fetchall()]
            return {"ticket_rows": t, "receipt_rows": r, "issuance_events": e,
                    "all_receipt_numbers": nums}
        finally:
            con.close()

    def manifest(self) -> dict | None:
        if not self.data_dir:
            return None
        p = self.data_dir / "legacy-sample-manifest.json"
        if not p.exists():
            return None
        return json.loads(p.read_text(encoding="utf-8"))

    # ---------------- 单个报送 ----------------
    def post_ticket(self, ticket_no: str, weight: float) -> tuple[int, dict]:
        return http("POST", self.base + "/api/tickets",
                    {"ticket_no": ticket_no, "weight_kg": weight}, timeout=60)

    def concurrent_direct(self, ticket_no: str, n: int, weight: float = 24000.0) -> dict:
        """本驱动进程内 N 线程 Barrier 齐发（独立于网页端点的第二路验证）。"""
        barrier = threading.Barrier(n)
        results: list[dict] = [None] * n  # type: ignore[list-item]
        lock = threading.Lock()

        def worker(i: int) -> None:
            barrier.wait(timeout=30)
            t0 = time.monotonic()
            st, body = self.post_ticket(ticket_no, weight)
            results[i] = {"idx": i, "status": st,
                          "receipt_no": body.get("receipt_no"),
                          "duplicate": body.get("duplicate"),
                          "issued_now": body.get("issued_now"),
                          "error": body.get("detail") or body.get("raw"),
                          "latency_ms": round((time.monotonic() - t0) * 1000, 1)}

        threads = [threading.Thread(target=worker, args=(i,), name=f"verify-cc-{i}") for i in range(n)]
        t0 = time.monotonic()
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=120)
        wall = round((time.monotonic() - t0) * 1000, 1)
        done = [r for r in results if r is not None]
        return {"ticket_no": ticket_no, "count": n, "wall_ms": wall, "responses": done,
                "distinct_receipts": sorted({r["receipt_no"] for r in done if r.get("receipt_no")}),
                "issued_now_count": sum(1 for r in done if r.get("issued_now")),
                "http_200_count": sum(1 for r in done if r["status"] == 200)}

    # ---------------- 轮次 ----------------
    def run_first(self) -> int:
        st, health = http("GET", self.base + "/api/health", timeout=10)
        self.check("采集器健康", st == 200 and health.get("ok") is True, f"status={st} pid={health.get('pid')}")
        pid = health.get("pid")
        self.evidence["pid_first"] = pid

        st, seq = http("GET", self.base + "/api/receipts/sequence", timeout=10)
        self.evidence["sequence_before"] = seq
        self.check("回执序号对账接口可用", st == 200 and "max_seq" in seq, json.dumps(seq, ensure_ascii=False))

        manifest = self.manifest()
        if manifest:
            self.evidence["legacy_manifest"] = {k: manifest[k] for k in ("sample", "sequence", "undelivered", "expected_after_fix")}
            leg = manifest["undelivered"]["ticket_no"]
            expected = manifest["undelivered"]["receipt_no"]
            leg_weight = 26780.4
            row = self.db_receipt(leg)
            if row:
                leg_weight = row["weight_kg"]
            st, body = self.post_ticket(leg, leg_weight)
            counts = self.db_counts(leg)
            self.evidence["legacy_replay"] = {"http": st, "body": body, "db_counts": counts}
            self.check("旧库“已入库未送达”单重报拿回原回执号",
                       st == 200 and body.get("receipt_no") == expected
                       and body.get("duplicate") is True,
                       f"http={st} resp={body.get('receipt_no')} expected={expected}")
            self.check("旧单库中仍只有 1 条回执、签发日志仍 1 条（不重复签发）",
                       counts["receipt_rows"] == 1 and counts["ticket_rows"] == 1
                       and counts["issuance_events"] == 1,
                       json.dumps(counts, ensure_ascii=False))
        else:
            self.check("跳号旧库样例清单存在（scripts/seed_legacy_db.py）", False,
                       f"未找到 {self.state_path} 同目录的 legacy-sample-manifest.json；"
                       "请先运行 python3 scripts/seed_legacy_db.py")

        # 全新单：先取库内已有号集合，报送后必须拿到不在集合中的号
        before_nums = set(self.db_counts("__none__")["all_receipt_numbers"]) if self.data_dir else set()
        gap_ticket = f"WB-VERIFY-GAP-{now_tag()}"
        st, body = self.post_ticket(gap_ticket, 12345.6)
        gap_receipt = body.get("receipt_no")
        counts = self.db_counts(gap_ticket)
        gap_db = self.db_receipt(gap_ticket)
        self.evidence["gap_new_ticket"] = {"ticket": gap_ticket, "http": st, "body": body, "db": counts,
                                           "receipt_numbers_before": sorted(before_nums)}
        self.check("跳号/已有旧库上全新单首次报送成功（不再 500）",
                   st == 200 and body.get("issued_now") is True and bool(gap_receipt),
                   f"http={st} receipt={gap_receipt} err={body.get('detail') or body.get('raw')}")
        self.check("新单拿到的回执号未被占用且与库一致",
                   gap_receipt not in before_nums and counts["receipt_rows"] == 1
                   and bool(gap_db) and gap_db["receipt_no"] == gap_receipt,
                   f"resp={gap_receipt} before_has={gap_receipt in before_nums} counts={counts}")
        st2, body2 = self.post_ticket(gap_ticket, 12345.6)
        self.check("新单立刻原样重报 -> 同一回执号且 duplicate=true",
                   st2 == 200 and body2.get("receipt_no") == gap_receipt and body2.get("duplicate") is True,
                   f"http={st2} resp={body2.get('receipt_no')} first={gap_receipt}")
        self.check("新单签发日志仅 1 条",
                   self.db_counts(gap_ticket)["issuance_events"] == 1,
                   f"events={self.db_counts(gap_ticket)['issuance_events']}")

        # 24 路直接并发同一张全新单
        cc_ticket = f"WB-VERIFY-CC-{now_tag()}"
        burst = self.concurrent_direct(cc_ticket, self.args.concurrency)
        cc_counts = self.db_counts(cc_ticket)
        cc_db = self.db_receipt(cc_ticket)
        self.evidence["concurrent_direct"] = burst | {"db_counts": cc_counts, "db_receipt": cc_db}
        self.check(f"{self.args.concurrency} 路并发同单全部 HTTP 200",
                   burst["http_200_count"] == self.args.concurrency and len(burst["responses"]) == self.args.concurrency,
                   f"200={burst['http_200_count']}/{self.args.concurrency} wall={burst['wall_ms']}ms")
        self.check("并发响应回执号全局唯一",
                   bool(cc_db) and burst["distinct_receipts"] == [cc_db["receipt_no"]],
                   f"resp_nos={burst['distinct_receipts']} db={cc_db and cc_db['receipt_no']}")
        self.check("并发下仅 1 个请求标记 issued_now（签发一次）",
                   burst["issued_now_count"] == 1,
                   f"issued_now 响应数={burst['issued_now_count']}；duplicate 响应="
                   f"{sum(1 for r in burst['responses'] if r.get('duplicate'))}")
        self.check("库中该单 tickets=1 / receipts=1 / receipt_issued 日志=1",
                   cc_counts["ticket_rows"] == 1 and cc_counts["receipt_rows"] == 1
                   and cc_counts["issuance_events"] == 1,
                   json.dumps({k: cc_counts[k] for k in ('ticket_rows', 'receipt_rows', 'issuance_events')}, ensure_ascii=False))

        # 网页按钮使用的服务端并发端点
        srv_ticket = f"WB-VERIFY-SRVCC-{now_tag()}"
        st, srv = http("POST", self.base + "/api/drill/concurrent-same-ticket",
                       {"ticket_no": srv_ticket, "count": 16, "weight_kg": 33333.3}, timeout=120)
        self.evidence["server_concurrent_endpoint"] = {"http": st, "body": srv}
        v = srv.get("verdict") or {}
        self.check("网页并发核验端点 /api/drill/concurrent-same-ticket 全绿",
                   st == 200 and srv.get("ok") is True and v.get("all_pass") is True,
                   f"http={st} verdict={json.dumps(v, ensure_ascii=False)}")

        st, seq_after = http("GET", self.base + "/api/receipts/sequence", timeout=10)
        self.evidence["sequence_after"] = seq_after

        self.state = {"pid": pid, "at": iso_now(), "round": "first",
                     "artifacts": {
                         "gap_ticket": gap_ticket, "gap_receipt": gap_receipt,
                         "cc_ticket": cc_ticket, "cc_receipt": cc_db and cc_db["receipt_no"],
                         "srvcc_ticket": srv_ticket,
                         "srvcc_receipt": (srv.get("db") or {}).get("receipt", {}).get("receipt_no"),
                         "legacy_ticket": manifest and manifest["undelivered"]["ticket_no"],
                         "legacy_receipt": manifest and manifest["undelivered"]["receipt_no"],
                     }}
        self._save_state()
        return self._finish()

    def run_post_restart(self) -> int:
        if self.state_path.exists():
            self.state = json.loads(self.state_path.read_text(encoding="utf-8"))
        st, health = http("GET", self.base + "/api/health", timeout=10)
        pid_after = health.get("pid")
        self.evidence["pid_after_restart"] = pid_after
        self.evidence["pid_before"] = self.state.get("pid")
        self.check("强制重启后采集器健康", st == 200 and health.get("ok") is True,
                   f"http={st} pid_before={self.state.get('pid')} pid_after={pid_after}"
                   "（容器内 PID 恒为 1 属正常；本机直跑应不同）")

        arts = (self.state.get("artifacts") or {})
        # 回放 first 轮全部已签发单号，必须原号返回且不新增签发日志
        for key_t, key_r in (("gap_ticket", "gap_receipt"), ("cc_ticket", "cc_receipt"),
                             ("srvcc_ticket", "srvcc_receipt"),
                             ("legacy_ticket", "legacy_receipt")):
            ticket = arts.get(key_t)
            expected = arts.get(key_r)
            if not ticket or not expected:
                continue
            weight = 24000.0
            row = self.db_receipt(ticket)
            if row:
                weight = row["weight_kg"]
            st, body = self.post_ticket(ticket, weight)
            counts = self.db_counts(ticket)
            self.evidence.setdefault("post_restart_replays", []).append(
                {"ticket": ticket, "expected": expected, "http": st, "resp": body.get("receipt_no"),
                 "counts": counts})
            self.check(f"重启后续报 {ticket} 拿回原号 {expected}",
                       st == 200 and body.get("receipt_no") == expected,
                       f"http={st} resp={body.get('receipt_no')}")
            self.check(f"重启后 {ticket} 仍只 1 条回执/1 条签发日志",
                       counts["receipt_rows"] == 1 and counts["issuance_events"] == 1,
                       f"receipt_rows={counts['receipt_rows']} events={counts['issuance_events']}")

        # 重启后的库（序号高水位已增长）上再做并发 + 新单
        cc2 = f"WB-VERIFY-POSTCC-{now_tag()}"
        burst = self.concurrent_direct(cc2, self.args.concurrency)
        counts = self.db_counts(cc2)
        db = self.db_receipt(cc2)
        self.evidence["post_restart_concurrent"] = burst | {"db_counts": counts, "db_receipt": db}
        self.check("重启后 24 路并发同单仍唯一",
                   burst["http_200_count"] == self.args.concurrency
                   and bool(db) and burst["distinct_receipts"] == [db["receipt_no"]]
                   and burst["issued_now_count"] == 1,
                   f"resp={burst['distinct_receipts']} db={db and db['receipt_no']} issued_now={burst['issued_now_count']}")
        self.check("重启后并发单库内 1 行回执 + 1 条签发日志",
                   counts["receipt_rows"] == 1 and counts["issuance_events"] == 1
                   and counts["ticket_rows"] == 1,
                   json.dumps({k: counts[k] for k in ('ticket_rows', 'receipt_rows', 'issuance_events')}, ensure_ascii=False))

        new2 = f"WB-VERIFY-POSTNEW-{now_tag()}"
        before = set(self.db_counts("__none__")["all_receipt_numbers"]) if self.data_dir else set()
        st, body = self.post_ticket(new2, 54321.0)
        after_db = self.db_receipt(new2)
        self.check("重启后全新单首次报送仍拿到未占用号码（无 500）",
                   st == 200 and bool(after_db) and body.get("receipt_no") == after_db["receipt_no"]
                   and after_db["receipt_no"] not in before,
                   f"http={st} resp={body.get('receipt_no')} db={after_db and after_db['receipt_no']}")

        st, seq = http("GET", self.base + "/api/receipts/sequence", timeout=10)
        self.evidence["sequence_after_post_restart"] = seq
        self._save_state()
        return self._finish()

    def _save_state(self) -> None:
        try:
            self.state_path.parent.mkdir(parents=True, exist_ok=True)
            self.state_path.write_text(json.dumps(self.state, ensure_ascii=False, indent=2), encoding="utf-8")
        except OSError as exc:
            print(f"[verify] 状态文件写入失败: {exc}", flush=True)

    def _finish(self) -> int:
        passed = sum(1 for c in self.checks if c["ok"])
        total = len(self.checks)
        result = {"finished_at": iso_now(), "round": self.args.round,
                  "passed": passed, "total": total, "checks": self.checks, **self.evidence}
        out = self.report_dir / f"verify-fix-{self.ts}-{self.args.round}.json"
        out.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        print(f"\n检查 {passed}/{total} 通过；结构化结果: {out}", flush=True)
        failed = [c for c in self.checks if not c["ok"]]
        for c in failed:
            print(f"  FAIL: {c['name']} :: {c['detail']}", flush=True)
        return 0 if not failed else 1

    def run(self) -> int:
        print(f"=== 修复验收 round={self.args.round} base={self.base} data={self.args.data_dir} ===", flush=True)
        if self.args.round == "post-restart":
            return self.run_post_restart()
        return self.run_first()


def main() -> int:
    ap = argparse.ArgumentParser(description="同单并发幂等 + 跳号旧库 + 重启续报 验收驱动")
    ap.add_argument("--base-url", default="http://127.0.0.1:8000")
    ap.add_argument("--data-dir", default=str(Path(__file__).resolve().parents[1] / "data"))
    ap.add_argument("--report-dir", default=str(Path(__file__).resolve().parents[1] / "reports"))
    ap.add_argument("--state-file", default=None)
    ap.add_argument("--round", choices=["first", "post-restart"], default="first")
    ap.add_argument("--concurrency", type=int, default=24)
    args = ap.parse_args()
    return Verifier(args).run()


if __name__ == "__main__":
    raise SystemExit(main())
