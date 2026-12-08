"""SQLite 归档与回执存储。

关键不变量：
- tickets.ticket_no 为主键 -> 同一单号无论重报多少次，归档表只有一条记录，
  report_count 记录被报送次数（用于证明“重报原单只留一条归档”）。
- receipts.ticket_no 唯一 -> 每张单只有一条回执；重报已完成的原单时返回原回执。
- 回执号格式固定为 ``R{UTCYYYYMMDD}-{seq:06d}``（receipt_no_for），旧库旧号
  永不改写、按原号对账。序号以**库内现有回执号后缀的最大值**为高水位启动，
  因此旧库即使有跳号（缺号/并发空号），重启后新单也一定分到未占用号码。
- “查已有回执 -> 分配序号 -> 插入回执”在 Storage 全局锁 + 单连接的一个临界区里
  由 get_or_create_receipt() 原子完成：同一单号的并发报送只有一个调用方
  created=True 并写一次签发日志，其余调用方拿到同一条已落库回执。
- 处理顺序由 main.ingest_ticket 保证：先归档、再写调试管道、最后原子签发回执。
  因此调试管道卡死时会出现“归档条数已增长、回执条数停滞”的典型现象。
"""
from __future__ import annotations

import sqlite3
import threading
import time
from datetime import datetime, timezone
from typing import Any


def now_ms() -> int:
    return int(time.time() * 1000)


def iso_ms(ms: int | None = None) -> str:
    ms = now_ms() if ms is None else ms
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}Z"


def receipt_no_for(seq: int, ms: int | None = None) -> str:
    ms = now_ms() if ms is None else ms
    day = datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime("%Y%m%d")
    return f"R{day}-{seq:06d}"


class Storage:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self._init_schema()
        with self._lock:
            # 序号高水位取“库内回执号数字后缀的最大值”，而不是 COUNT(*)：
            # 旧库存在跳号（缺号）时 COUNT 会小于最大后缀，按 COUNT+1 分配会
            # 撞已有回执号主键（修复前新单因此 500）。max 高水位保证下一号未占用。
            self._receipt_seq = self._max_receipt_seq_locked()

    @staticmethod
    def receipt_seq_suffix(receipt_no: str) -> int | None:
        """从原格式 ``R20261208-000055`` 中解析序号后缀 55；无法解析返回 None。"""
        if not receipt_no or "-" not in receipt_no:
            return None
        tail = receipt_no.rsplit("-", 1)[1].strip()
        return int(tail) if tail.isdigit() else None

    def _max_receipt_seq_locked(self) -> int:
        """调用方必须持有 self._lock。扫描全部回执号取最大数字后缀。"""
        rows = self.conn.execute("SELECT receipt_no FROM receipts").fetchall()
        high = 0
        for row in rows:
            seq = self.receipt_seq_suffix(row["receipt_no"])
            if seq is not None and seq > high:
                high = seq
        return high

    def _init_schema(self) -> None:
        with self._lock:
            self.conn.executescript(
                """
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
            )
            self.conn.commit()

    # ---------- 归档 ----------
    def archive_ticket(self, ticket_no: str, weight_kg: float, vehicle: str | None) -> dict[str, Any]:
        """归档一张过磅单。返回 created(是否首次归档) 与累计报送次数。"""
        ms = now_ms()
        with self._lock:
            row = self.conn.execute(
                "SELECT ticket_no, report_count FROM tickets WHERE ticket_no=?", (ticket_no,)
            ).fetchone()
            if row is None:
                self.conn.execute(
                    "INSERT INTO tickets(ticket_no, weight_kg, vehicle, first_seen_ms, archived_ms, report_count)"
                    " VALUES (?,?,?,?,?,1)",
                    (ticket_no, float(weight_kg), vehicle, ms, ms),
                )
                self.conn.commit()
                return {"created": True, "report_count": 1, "archived_ms": ms}
            self.conn.execute(
                "UPDATE tickets SET report_count=report_count+1, archived_ms=? WHERE ticket_no=?",
                (ms, ticket_no),
            )
            self.conn.commit()
            return {"created": False, "report_count": int(row["report_count"]) + 1, "archived_ms": ms}

    def get_ticket(self, ticket_no: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM tickets WHERE ticket_no=?", (ticket_no,)).fetchone()
            return dict(row) if row else None

    def count_tickets(self) -> int:
        with self._lock:
            return int(self.conn.execute("SELECT COUNT(*) FROM tickets").fetchone()[0])

    def count_ticket_rows(self, ticket_no: str) -> int:
        """某个单号在归档表中的行数（主键约束下恒为 0 或 1）。"""
        with self._lock:
            return int(
                self.conn.execute("SELECT COUNT(*) FROM tickets WHERE ticket_no=?", (ticket_no,)).fetchone()[0]
            )

    def count_receipts(self) -> int:
        with self._lock:
            return int(self.conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0])

    def pending_tickets(self) -> list[dict[str, Any]]:
        """已归档但还没有回执的单（即被调试管道拖住的积压）。"""
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT t.ticket_no, t.weight_kg, t.vehicle, t.archived_ms, t.report_count
                FROM tickets t
                LEFT JOIN receipts r ON r.ticket_no = t.ticket_no
                WHERE r.ticket_no IS NULL
                ORDER BY t.archived_ms ASC, t.rowid ASC
                """
            ).fetchall()
            return [dict(r) for r in rows]

    # ---------- 回执 ----------
    def _allocate_receipt_no_locked(self, receipt_ms: int) -> str:
        """在持锁状态下分配一个**确认未占用**的原格式回执号。

        以内存高水位 ``_receipt_seq`` 递增；若该号在库中已存在（跳号库的
        极端情况、外部写入或多进程竞争），继续递增直到找到空号。
        """
        day_ms = receipt_ms
        for _ in range(10000):
            self._receipt_seq += 1
            seq = self._receipt_seq
            receipt_no = receipt_no_for(seq, day_ms)
            clash = self.conn.execute(
                "SELECT 1 FROM receipts WHERE receipt_no=? LIMIT 1", (receipt_no,)
            ).fetchone()
            if clash is None:
                return receipt_no
        raise RuntimeError("无法分配未占用的回执号（序号空间异常）")

    def next_receipt_no(self) -> str:
        """分配下一个回执号（兼容旧调用方；新受理路径请用 get_or_create_receipt）。"""
        with self._lock:
            return self._allocate_receipt_no_locked(now_ms())

    def receipt_sequence_info(self) -> dict[str, Any]:
        """回执序号对账信息：总数、最大后缀、下一号、缺口清单。"""
        with self._lock:
            numbers = [r["receipt_no"] for r in self.conn.execute("SELECT receipt_no FROM receipts")]
            suffixes = sorted(
                {s for n in numbers if (s := self.receipt_seq_suffix(n)) is not None}
            )
            present = set(suffixes)
            max_seq = suffixes[-1] if suffixes else 0
            gaps = [s for s in range(1, max_seq + 1) if s not in present]
            return {
                "receipt_count": len(numbers),
                "max_seq": max_seq,
                "next_seq": self._receipt_seq + 1,
                "gaps": gaps,
                "receipt_format": "R{UTCYYYYMMDD}-{seq:06d}",
            }

    def get_or_create_receipt(
        self,
        *,
        ticket_no: str,
        weight_kg: float,
        pid: int,
        accepted_ms: int,
        receipt_ms: int | None = None,
    ) -> tuple[dict[str, Any], bool]:
        """同一 ``ticket_no`` 的回执**原子 find-or-create**（幂等签发核心）。

        在 Storage 全局锁内一次性完成：查已有回执 -> 分配未占用回执号 ->
        插入并提交。返回 ``(receipt_row, created)``：

        - 已存在回执（顺序重报、重启后续报、并发竞争中的落败方）：
          ``created=False``，返回库里那条唯一回执（原号、原时间戳）；
        - 首次签发：``created=True``，调用方据此只写一次签发日志。

        插入若遇 ``IntegrityError``（多进程/外部写入竞争），回滚后重查；
        若冲突的是回执号主键而非本单唯一约束，则重新分配再试，保证
        不会把“归档成功但无回执”或 500 留给调用方。
        """
        receipt_ms = receipt_ms or now_ms()
        wait_ms = max(0, receipt_ms - accepted_ms)
        with self._lock:
            existing = self.conn.execute(
                "SELECT * FROM receipts WHERE ticket_no=?", (ticket_no,)
            ).fetchone()
            if existing is not None:
                return dict(existing), False

            for _attempt in range(64):
                receipt_no = self._allocate_receipt_no_locked(receipt_ms)
                try:
                    self.conn.execute(
                        "INSERT INTO receipts(receipt_no, ticket_no, weight_kg, pid, accepted_ms,"
                        " receipt_ms, wait_ms, duplicate) VALUES (?,?,?,?,?,?,?,?)",
                        (
                            receipt_no,
                            ticket_no,
                            float(weight_kg),
                            pid,
                            accepted_ms,
                            receipt_ms,
                            wait_ms,
                            0,
                        ),
                    )
                    self.conn.commit()
                except sqlite3.IntegrityError:
                    # 并发/外部写入撞唯一约束：不能用 INSERT OR IGNORE 静默吞掉，
                    # 必须回滚并以库内现状为准重新裁决。
                    self.conn.rollback()
                    row = self.conn.execute(
                        "SELECT * FROM receipts WHERE ticket_no=?", (ticket_no,)
                    ).fetchone()
                    if row is not None:
                        return dict(row), False
                    # 本单仍无回执：冲突来自 receipt_no 主键（序号竞争），换号重试。
                    continue
                row = self.conn.execute(
                    "SELECT * FROM receipts WHERE ticket_no=?", (ticket_no,)
                ).fetchone()
                assert row is not None  # 同连接刚提交且持锁
                return dict(row), True
            raise RuntimeError(f"回执签发竞争失败: ticket={ticket_no}")

    def insert_receipt(
        self,
        receipt_no: str,
        ticket_no: str,
        weight_kg: float,
        pid: int,
        accepted_ms: int,
        receipt_ms: int,
        duplicate: bool = False,
    ) -> dict[str, Any] | None:
        """旧式直接插入（保留给兼容/脚本）。

        注意：不再使用 ``INSERT OR IGNORE`` 静默丢弃冲突——冲突时回滚并返回
        该单号已有的回执行（可能属于另一个回执号），由调用方以返回行为准。
        """
        wait_ms = max(0, receipt_ms - accepted_ms)
        with self._lock:
            try:
                self.conn.execute(
                    "INSERT INTO receipts(receipt_no, ticket_no, weight_kg, pid, accepted_ms,"
                    " receipt_ms, wait_ms, duplicate) VALUES (?,?,?,?,?,?,?,?)",
                    (
                        receipt_no,
                        ticket_no,
                        float(weight_kg),
                        pid,
                        accepted_ms,
                        receipt_ms,
                        wait_ms,
                        1 if duplicate else 0,
                    ),
                )
                self.conn.commit()
            except sqlite3.IntegrityError:
                self.conn.rollback()
            return self.get_receipt(ticket_no)

    def get_receipt(self, ticket_no: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM receipts WHERE ticket_no=?", (ticket_no,)).fetchone()
            return dict(row) if row else None

    def receipts_for_tickets(self, ticket_nos: list[str]) -> list[dict[str, Any]]:
        if not ticket_nos:
            return []
        placeholders = ",".join("?" * len(ticket_nos))
        with self._lock:
            rows = self.conn.execute(
                f"SELECT * FROM receipts WHERE ticket_no IN ({placeholders}) ORDER BY receipt_ms ASC",
                ticket_nos,
            ).fetchall()
            return [dict(r) for r in rows]

    def recent_receipts(self, limit: int = 12) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM receipts ORDER BY receipt_ms DESC, rowid DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in reversed([dict(r) for r in rows])]

    def recent_tickets(self, limit: int = 12) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM tickets ORDER BY archived_ms DESC, rowid DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in rows]

    def count_tickets_since(self, ms: int) -> int:
        with self._lock:
            return int(
                self.conn.execute("SELECT COUNT(*) FROM tickets WHERE archived_ms > ?", (ms,)).fetchone()[0]
            )

    # ---------- 演练事件 ----------
    def log_event(self, kind: str, detail: str = "") -> None:
        with self._lock:
            self.conn.execute("INSERT INTO drill_events(ts_ms, kind, detail) VALUES (?,?,?)", (now_ms(), kind, detail))
            self.conn.commit()

    def count_events(self, kind: str, needle: str | None = None) -> int:
        """统计某类事件条数；needle 非空时要求 detail 包含该子串（用于按单号核对）。"""
        with self._lock:
            if needle is None:
                return int(
                    self.conn.execute("SELECT COUNT(*) FROM drill_events WHERE kind=?", (kind,)).fetchone()[0]
                )
            return int(
                self.conn.execute(
                    "SELECT COUNT(*) FROM drill_events WHERE kind=? AND instr(detail, ?) > 0",
                    (kind, needle),
                ).fetchone()[0]
            )

    def count_receipt_issued_for_ticket(self, ticket_no: str) -> int:
        """某张单的 receipt_issued 签发日志条数（修复后必须恒为 1）。"""
        return self.count_events("receipt_issued", f"ticket={ticket_no}")

    def recent_events(self, limit: int = 60) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM drill_events ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in reversed([dict(r) for r in rows])]

    def reset(self) -> None:
        """清空业务数据与演练事件（调试管道由调用方负责重建）。"""
        with self._lock:
            self.conn.execute("DELETE FROM receipts")
            self.conn.execute("DELETE FROM tickets")
            self.conn.execute("DELETE FROM drill_events")
            self.conn.commit()
            self._receipt_seq = 0
