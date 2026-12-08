#!/usr/bin/env python3
"""生成“带跳号的旧库样例” SQLite 数据卷（data/archive.db）。

用途
----
修复前的受理逻辑用 ``SELECT COUNT(*) FROM receipts`` 初始化回执序号：
旧库一旦存在跳号（并发竞争产生的空号、手工清理、历史故障留下的缺口），
COUNT 与“最大回执后缀”不一致，重启后第一张新单就可能分到一个**已被占用**
的回执号：``receipts.receipt_no`` 主键冲突被 ``INSERT OR IGNORE`` 静默丢弃，
随后取回执行得到 None，受理端点抛 TypeError -> 归档已成功却返回 500。

本脚本造一个确定性的跳号旧库：

    已存在回执后缀：1, 2, 3, 5, 7, 9   （缺口 4, 6, 8；共 6 条）
    - 旧代码重启后序号计数器 = COUNT(*) = 6，下一个号 = 7
      -> R{day}-000007 已存在（WB-LEGACY-0005）-> 新单 500；
    - 修复后按库内最大后缀 high-water = 9 初始化，下一个号 = 10
      -> R{day}-000010 必然未占用。

另外植入一张“回执已入库、但地磅没收到响应”的旧单
``WB-LEGACY-UNDELIVERED-01`` -> ``R{day}-000009``：
重启后原样重报必须拿回这个原号（旧回执按原号对账，绝不重新签发）。

回执号格式与生产完全一致：``R{UTC YYYYMMDD}-{seq:06d}``，不改动任何旧号。

用法
----
    python3 scripts/seed_legacy_db.py                 # 写入仓库 ./data
    python3 scripts/seed_legacy_db.py --data-dir /tmp/xxx
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS tickets (
    ticket_no      TEXT PRIMARY KEY,
    weight_kg      REAL NOT NULL,
    vehicle        TEXT,
    first_seen_ms  INTEGER NOT NULL,
    archived_ms    INTEGER NOT NULL,
    report_count   INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS receipts (
    receipt_no   TEXT PRIMARY KEY,
    ticket_no    TEXT NOT NULL UNIQUE,
    weight_kg    REAL NOT NULL,
    pid          INTEGER NOT NULL,
    accepted_ms  INTEGER NOT NULL,
    receipt_ms   INTEGER NOT NULL,
    wait_ms      INTEGER NOT NULL,
    duplicate    INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS drill_events (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_ms   INTEGER NOT NULL,
    kind    TEXT NOT NULL,
    detail  TEXT
);
"""

# (ticket_no, 回执序号后缀, 重量, 车牌, 历史报送次数, 说明)
SEED_ROWS = [
    ("WB-LEGACY-0001", 1, 18230.5, "鲁A·D8231", 1, "连续旧号"),
    ("WB-LEGACY-0002", 2, 22100.0, "鲁B·K5520", 1, "连续旧号"),
    ("WB-LEGACY-0003", 3, 31500.25, "冀J·T1187", 2, "历史上重报过一次的旧单"),
    ("WB-LEGACY-0004", 5, 19870.0, "豫E·M7742", 1, "缺口 000004（旧并发竞争留下的空号）"),
    ("WB-LEGACY-0005", 7, 42050.75, "苏C·H3096", 1, "缺口 000006；旧代码重启后新单会撞 000007"),
    ("WB-LEGACY-UNDELIVERED-01", 9, 26780.4, "皖K·Q6618", 1,
     "回执 R…000009 已入库，但 HTTP 响应未送达地磅；重启后重报应拿回原号（缺口 000008）"),
]


def now_ms() -> int:
    return int(time.time() * 1000)


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    ap = argparse.ArgumentParser(description="生成带跳号的旧库样例 data/archive.db")
    ap.add_argument("--data-dir", default=str(root / "data"), help="SQLite 数据卷目录（默认仓库 ./data）")
    ap.add_argument("--pid", type=int, default=19001, help="写入旧回执的采集器 PID（仅样例字段）")
    args = ap.parse_args()

    data_dir = Path(args.data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)
    db_path = data_dir / "archive.db"

    # 样例播种器：重建一个干净的样例库，避免与既有演练库混在一起。
    for suffix in ("", "-wal", "-shm"):
        p = Path(str(db_path) + suffix)
        if p.exists():
            p.unlink()

    day = datetime.now(tz=timezone.utc).strftime("%Y%m%d")
    base_ms = now_ms() - 10 * 60 * 1000  # 10 分钟前的旧库
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.executescript(SCHEMA)

        seeded_receipts = []
        for i, (ticket_no, seq, weight, vehicle, report_count, _note) in enumerate(SEED_ROWS):
            accepted_ms = base_ms + i * 1700
            receipt_ms = accepted_ms + 12 + i  # 旧链路回执耗时十几 ms
            receipt_no = f"R{day}-{seq:06d}"
            conn.execute(
                "INSERT INTO tickets(ticket_no, weight_kg, vehicle, first_seen_ms, archived_ms, report_count)"
                " VALUES (?,?,?,?,?,?)",
                (ticket_no, weight, vehicle, accepted_ms, receipt_ms, report_count),
            )
            conn.execute(
                "INSERT INTO receipts(receipt_no, ticket_no, weight_kg, pid, accepted_ms,"
                " receipt_ms, wait_ms, duplicate) VALUES (?,?,?,?,?,?,?,?)",
                (receipt_no, ticket_no, weight, args.pid, accepted_ms, receipt_ms,
                 receipt_ms - accepted_ms, 0),
            )
            conn.execute(
                "INSERT INTO drill_events(ts_ms, kind, detail) VALUES (?,?,?)",
                (receipt_ms, "receipt_issued",
                 f"receipt={receipt_no} ticket={ticket_no} weight={weight} wait={receipt_ms - accepted_ms}ms "
                 f"(seeded legacy sample)"),
            )
            seeded_receipts.append({"receipt_no": receipt_no, "ticket_no": ticket_no, "seq": seq})

        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()

    # 检查点后删除 WAL/SHM，留下一个自包含的 archive.db 样例；
    # 采集器首次打开时会重新启用 WAL 并生成 -wal/-shm。
    for suffix in ("-wal", "-shm"):
        p = Path(str(db_path) + suffix)
        if p.exists():
            p.unlink()

    seqs = [row["seq"] for row in seeded_receipts]
    max_seq = max(seqs)
    gaps = [s for s in range(1, max_seq + 1) if s not in set(seqs)]
    undelivered = next(r for r in seeded_receipts if r["ticket_no"] == "WB-LEGACY-UNDELIVERED-01")
    undelivered_weight = next(row[2] for row in SEED_ROWS if row[0] == "WB-LEGACY-UNDELIVERED-01")
    manifest = {
        "sample": "gapped-legacy-db",
        "generated_at_iso": datetime.now(tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "db_path": str(db_path),
        "receipt_format": "R{UTC YYYYMMDD}-{seq:06d}（与线上原格式一致，旧号不改写）",
        "day_prefix": day,
        "seeded_receipts": seeded_receipts,
        "seeded_rows": [
            {"ticket_no": t, "seq": s, "weight_kg": w, "vehicle": v, "report_count": rc, "note": note}
            for (t, s, w, v, rc, note) in SEED_ROWS
        ],
        "sequence": {
            "receipt_count": len(seqs),
            "seq_suffixes": seqs,
            "max_seq": max_seq,
            "gaps": gaps,
            "old_code_counter_init": "COUNT(*)=%d -> 下一个序号 %d（撞已存在的 R%s-%06d）"
                                     % (len(seqs), len(seqs) + 1, day, len(seqs) + 1),
            "fixed_code_next_seq": max_seq + 1,
            "fixed_code_first_new_receipt": f"R{day}-{max_seq + 1:06d}",
        },
        "undelivered": {
            "ticket_no": undelivered["ticket_no"],
            "receipt_no": undelivered["receipt_no"],
            "weight_kg": undelivered_weight,
            "note": "回执已入库但未送达地磅；重启后原样重报必须返回此原号",
        },
        "expected_after_fix": {
            "legacy_undelivered_replay_receipt": undelivered["receipt_no"],
            "first_brand_new_ticket_receipt": f"R{day}-{max_seq + 1:06d}",
            "concurrent_same_ticket_distinct_receipts": 1,
            "receipt_issued_log_rows_per_ticket": 1,
        },
    }
    manifest_path = data_dir / "legacy-sample-manifest.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"[seed] 跳号旧库已生成: {db_path}")
    print(f"[seed] 回执后缀={seqs} 缺口={gaps} 最大后缀={max_seq}")
    print(f"[seed] 旧代码重启后首张新单会撞号 -> 500；修复后首张新单 -> {manifest['expected_after_fix']['first_brand_new_ticket_receipt']}")
    print(f"[seed] 未送达旧单 {undelivered['ticket_no']} -> 原回执 {undelivered['receipt_no']}")
    print(f"[seed] 清单: {manifest_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
