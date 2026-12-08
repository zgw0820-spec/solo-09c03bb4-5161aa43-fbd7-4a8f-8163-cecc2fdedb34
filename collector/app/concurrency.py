"""同一张过磅单的并发报送核验（修复 /api/tickets 幂等性的验证工具）。

网页“并发报同一张单”按钮调用 :func:`fan_out_same_ticket`：在采集器进程内
开 N 个线程，用 ``threading.Barrier`` 让它们同时对**本机真实 HTTP 端点**
``POST {COLLECTOR_SELF_URL}/api/tickets`` 发同一单号、同一重量的请求，
收集每个响应，再由调用方对照 SQLite 中的唯一回执。

这不是进程内直接调用——请求仍经过 uvicorn -> FastAPI -> AnyIO 工作线程池
-> Storage 锁的完整链路，因此能真实暴露/验证并发 check-then-act 竞争。
"""
from __future__ import annotations

import json
import threading
import time
import urllib.error
import urllib.request
from typing import Any


def _post_once(base_url: str, payload: dict[str, Any], timeout: float) -> dict[str, Any]:
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        base_url.rstrip("/") + "/api/tickets",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = json.loads(resp.read().decode("utf-8", "replace"))
        return {
            "status": resp.status,
            "ok": resp.status == 200,
            "receipt_no": body.get("receipt_no"),
            "ticket_no": body.get("ticket_no"),
            "duplicate": bool(body.get("duplicate")),
            "idempotent_replay": bool(body.get("idempotent_replay")),
            "report_count": body.get("report_count"),
            "pid": body.get("pid"),
            "wait_ms": body.get("wait_ms"),
            "latency_ms": round((time.monotonic() - t0) * 1000, 1),
            "error": None,
        }
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")[:500]
        return {
            "status": exc.code,
            "ok": False,
            "receipt_no": None,
            "latency_ms": round((time.monotonic() - t0) * 1000, 1),
            "error": raw,
        }
    except Exception as exc:  # noqa: BLE001 - 每个并发请求的异常都要带回页面
        return {
            "status": 0,
            "ok": False,
            "receipt_no": None,
            "latency_ms": round((time.monotonic() - t0) * 1000, 1),
            "error": repr(exc),
        }


def fan_out_same_ticket(
    base_url: str,
    ticket_no: str,
    weight_kg: float,
    count: int = 16,
    vehicle: str | None = None,
    timeout: float = 90.0,
) -> dict[str, Any]:
    """N 路齐发同一张单，返回逐请求结果与汇总（不查库；库对照由调用方做）。"""
    count = max(2, min(int(count), 64))
    payload = {"ticket_no": ticket_no, "weight_kg": float(weight_kg)}
    if vehicle:
        payload["vehicle"] = vehicle

    barrier = threading.Barrier(count)
    responses: list[dict[str, Any]] = [None] * count  # type: ignore[list-item]
    errors: list[str] = []

    def worker(idx: int) -> None:
        try:
            barrier.wait(timeout=30)
        except threading.BrokenBarrierError:
            errors.append(f"barrier broken at worker {idx}")
            return
        responses[idx] = _post_once(base_url, payload, timeout)
        responses[idx]["idx"] = idx

    threads = [threading.Thread(target=worker, args=(i,), name=f"same-ticket-cc-{i}")
               for i in range(count)]
    t0 = time.monotonic()
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=timeout + 30)
    wall_ms = round((time.monotonic() - t0) * 1000, 1)

    done = [r for r in responses if r is not None]
    receipt_numbers = sorted({r.get("receipt_no") for r in done if r.get("receipt_no")})
    status_counts: dict[str, int] = {}
    for r in done:
        status_counts[str(r["status"])] = status_counts.get(str(r["status"]), 0) + 1
    return {
        "ticket_no": ticket_no,
        "requested": count,
        "completed": len(done),
        "wall_ms": wall_ms,
        "status_counts": status_counts,
        "distinct_response_receipts": receipt_numbers,
        "distinct_response_count": len(receipt_numbers),
        "all_http_ok": all(r["ok"] for r in done) and len(done) == count,
        "responses": done,
        "barrier_errors": errors,
    }
