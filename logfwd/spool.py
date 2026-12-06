"""持久化 spool：SQLite 元数据 + 独立载荷文件。

设计要点
--------
* 每个 source 有一条单调字节流，偏移量在滚动前后连续。行边界一定落在
  ``\\n`` 上，因此所有偏移量都是行对齐的，按字节截断不会切坏一行。
* 每个 chunk 是一个载荷文件（若干完整行的字节拼接）+ 一行 DB 记录。
  先 fsync 载荷、rename，再提交 DB；崩溃后以 DB 为准做孤儿对账。
* ``file`` 策略：整个 chunk 被 ACK 覆盖后才回收；空间受限时整 chunk 淘汰。
* ``byte`` 策略：ACK 到哪就把前缀截到哪（即时回收已确认字节）；空间受限
  时可以只淘汰 chunk 前缀，按实际需要释放字节。
* 任何无法再送达的区间都写入 gaps 表，重启后照样能通过 GAP 消息告知接收端，
  verify 阶段据此做"送达 + 缺口"全覆盖对账。
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from dataclasses import dataclass
from typing import Any

SCHEMA_VERSION = 1

# 文件尚未贡献任何字节（未产出 chunk）时的占位流起点
UNBOUND = -1

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sources (
    name         TEXT PRIMARY KEY,
    priority     INTEGER NOT NULL,
    next_off     INTEGER NOT NULL DEFAULT 0,
    acked_offset INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS files (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    source    TEXT NOT NULL,
    path      TEXT NOT NULL,
    inode     INTEGER NOT NULL,
    log_id    TEXT,
    size      INTEGER NOT NULL DEFAULT 0,
    start_off INTEGER NOT NULL,
    end_off   INTEGER,
    read_pos  INTEGER NOT NULL DEFAULT 0,
    header_len INTEGER NOT NULL DEFAULT 0,
    reaped    INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS chunks (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    source    TEXT NOT NULL,
    start_off INTEGER NOT NULL,
    end_off   INTEGER NOT NULL,
    lines     INTEGER NOT NULL,
    status    TEXT NOT NULL DEFAULT 'pending'
);
CREATE TABLE IF NOT EXISTS gaps (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    source    TEXT NOT NULL,
    start_off INTEGER NOT NULL,
    end_off   INTEGER NOT NULL,
    reason    TEXT NOT NULL,
    acked     INTEGER NOT NULL DEFAULT 0,
    recorded  REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_chunks_src_off ON chunks(source, start_off);
CREATE INDEX IF NOT EXISTS idx_gaps_src_off   ON gaps(source, start_off);
"""


@dataclass
class Gap:
    source: str
    start_off: int
    end_off: int
    reason: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "source": self.source,
            "start_off": self.start_off,
            "end_off": self.end_off,
            "reason": self.reason,
        }


@dataclass
class Batch:
    source: str
    chunk_id: int
    start_off: int  # 本批在流中的起始偏移
    end_off: int  # 本批在流中的结束偏移
    data: bytes
    chunk_end: int  # 所属 chunk 的结束偏移（本批可能只是 chunk 的一段）


class Spool:
    """线程安全的 spool 门面；所有公开方法内部持锁。"""

    def __init__(self, db_path: str, spool_dir: str, policy: str) -> None:
        if policy not in ("file", "byte"):
            raise ValueError("policy 必须是 file 或 byte")
        self.policy = policy
        self.db_path = db_path
        self.spool_dir = spool_dir
        self.chunk_dir = os.path.join(spool_dir, "chunks")
        os.makedirs(self.chunk_dir, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.executescript(SCHEMA)
        self._meta_set("schema_version", str(SCHEMA_VERSION))
        self._meta_set("policy", policy)
        self.evicted_bytes = 0
        self.evicted_lines = 0
        self.reaped_files = 0
        self._migrate_files_unique()
        self._reconcile_orphans()
        self._conn.commit()

    def _migrate_files_unique(self) -> None:
        """旧库 files 表迁移：去 UNIQUE(source,inode)，补 log_id/header_len 列。"""
        row = self._conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='files'"
        ).fetchone()
        sql = row["sql"] or ""
        cols = {
            r["name"]
            for r in self._conn.execute("PRAGMA table_info(files)").fetchall()
        }
        if "UNIQUE(source, inode)" in sql or "log_id" not in cols:
            self._conn.executescript(
                """
                ALTER TABLE files RENAME TO files_old;
                CREATE TABLE files (
                    id        INTEGER PRIMARY KEY AUTOINCREMENT,
                    source    TEXT NOT NULL,
                    path      TEXT NOT NULL,
                    inode     INTEGER NOT NULL,
                    log_id    TEXT,
                    size      INTEGER NOT NULL DEFAULT 0,
                    start_off INTEGER NOT NULL,
                    end_off   INTEGER,
                    read_pos  INTEGER NOT NULL DEFAULT 0,
                    header_len INTEGER NOT NULL DEFAULT 0,
                    reaped    INTEGER NOT NULL DEFAULT 0
                );
                INSERT INTO files
                    SELECT id,source,path,inode,
                           NULL AS log_id,
                           size,start_off,end_off,read_pos,
                           0 AS header_len, reaped FROM files_old;
                DROP TABLE files_old;
                """
            )

    # ------------------------------------------------------------------ 基础

    def _payload_path(self, chunk_id: int) -> str:
        return os.path.join(self.chunk_dir, f"{chunk_id}.payload")

    def _meta_get(self, k: str) -> str | None:
        row = self._conn.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
        return row["v"] if row else None

    def _meta_set(self, k: str, v: str) -> None:
        self._conn.execute(
            "INSERT INTO meta(k,v) VALUES(?,?) "
            "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
            (k, v),
        )

    def close(self) -> None:
        with self._lock:
            if getattr(self, "_closed", False):
                return
            self._conn.commit()
            self._conn.close()
            self._closed = True

    def _fsync_dir(self, path: str) -> None:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    # ----------------------------------------------------------- 启动对账

    def _reconcile_orphans(self) -> None:
        """崩溃恢复：DB 有记录但载荷丢失 -> 记缺口；载荷存在但 DB 无记录 -> 删除。"""
        known = {
            row["id"]
            for row in self._conn.execute("SELECT id FROM chunks").fetchall()
        }
        on_disk: set[int] = set()
        for name in os.listdir(self.chunk_dir):
            if not name.endswith(".payload"):
                continue
            try:
                on_disk.add(int(name[: -len(".payload")]))
            except ValueError:
                continue
        for cid in on_disk - known:
            # 孤儿载荷：对应事务没提交，直接丢弃
            try:
                os.unlink(self._payload_path(cid))
            except FileNotFoundError:
                pass
        for cid in sorted(known - on_disk):
            row = self._conn.execute(
                "SELECT * FROM chunks WHERE id=?", (cid,)
            ).fetchone()
            if row is None or row["status"] != "pending":
                continue
            self._record_gap_locked(
                row["source"],
                row["start_off"],
                row["end_off"],
                "lost_spool_chunk_on_restart",
            )
            self.evicted_bytes += row["end_off"] - row["start_off"]
            self.evicted_lines += row["lines"]
            self._conn.execute("DELETE FROM chunks WHERE id=?", (cid,))

    # ------------------------------------------------------------- sources

    def register_source(self, name: str, priority: int) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO sources(name, priority) VALUES(?,?)",
                (name, priority),
            )
            self._conn.commit()

    def sources(self) -> list[sqlite3.Row]:
        with self._lock:
            return list(
                self._conn.execute(
                    "SELECT * FROM sources ORDER BY priority, name"
                ).fetchall()
            )

    def get_source(self, name: str) -> sqlite3.Row | None:
        with self._lock:
            return self._conn.execute(
                "SELECT * FROM sources WHERE name=?", (name,)
            ).fetchone()

    # --------------------------------------------------------------- files

    def register_file(
        self,
        source: str,
        path: str,
        inode: int,
        start_off: int,
        log_id: str | None = None,
        header_len: int = 0,
    ) -> int:
        """登记文件。

        权威身份是 writer 写入的 ``log_id``（唯一、跨 rename 不变、inode
        回收复用也不撞号）。同一 source 下只要出现过相同 log_id（即使旧记录
        已 reap，文件可能只是被 rename 后又扫到），就复用该身份并更新路径，
        绝不插入第二行。没有 log_id 时退化为"未 reap + 同 inode"判定。
        """
        with self._lock:
            if log_id is not None:
                existing = self._conn.execute(
                    "SELECT id FROM files WHERE source=? AND log_id=? "
                    "ORDER BY id LIMIT 1",
                    (source, log_id),
                ).fetchone()
            else:
                existing = self._conn.execute(
                    "SELECT id FROM files WHERE source=? AND inode=? "
                    "AND reaped=0 AND log_id IS NULL",
                    (source, inode),
                ).fetchone()
            if existing is not None:
                fid = int(existing["id"])
                # 复用时刷新路径/inode，并解除可能的 reap 标记（文件仍活着）
                self._conn.execute(
                    "UPDATE files SET path=?, inode=?, reaped=0, "
                    "header_len=? WHERE id=?",
                    (path, inode, header_len, fid),
                )
                self._conn.commit()
                return fid
            cur = self._conn.execute(
                "INSERT INTO files(source, path, inode, log_id, start_off, "
                "header_len) VALUES(?,?,?,?,?,?)",
                (source, path, inode, log_id, start_off, header_len),
            )
            self._conn.commit()
            return int(cur.lastrowid)

    def get_file_by_log_id(self, source: str, log_id: str) -> sqlite3.Row | None:
        with self._lock:
            return self._conn.execute(
                "SELECT * FROM files WHERE source=? AND log_id=? AND reaped=0",
                (source, log_id),
            ).fetchone()

    def get_any_file_by_log_id(
        self, source: str, log_id: str
    ) -> sqlite3.Row | None:
        """按权威身份查任意一行（含已 reap）。

        滚动 rename 会让已离开内存队列、被按陈旧路径标记 reap 的文件，在更
        老的滚动名（.2/.3）下被再次扫到。用它判断该身份是否早已读到 EOF，
        避免把已完整入库的文件从头重读、整文件内容作为新流字节重复入库。
        """
        with self._lock:
            return self._conn.execute(
                "SELECT * FROM files WHERE source=? AND log_id=? "
                "ORDER BY id LIMIT 1",
                (source, log_id),
            ).fetchone()

    def known_inodes(self, source: str) -> set[int]:
        """该 source 全部历史（含已 reap）出现过的 inode。"""
        with self._lock:
            return {
                int(r["inode"])
                for r in self._conn.execute(
                    "SELECT DISTINCT inode FROM files WHERE source=?",
                    (source,),
                ).fetchall()
            }

    def get_file(self, source: str, inode: int) -> sqlite3.Row | None:
        with self._lock:
            return self._conn.execute(
                "SELECT * FROM files WHERE source=? AND inode=? AND reaped=0",
                (source, inode),
            ).fetchone()

    def files(self, source: str | None = None) -> list[sqlite3.Row]:
        with self._lock:
            if source is None:
                return list(self._conn.execute("SELECT * FROM files").fetchall())
            return list(
                self._conn.execute(
                    "SELECT * FROM files WHERE source=? ORDER BY id", (source,)
                ).fetchall()
            )

    def mark_file_read(self, file_id: int, read_pos: int, size: int) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE files SET read_pos=?, size=? WHERE id=?",
                (read_pos, size, file_id),
            )

    def mark_file_finished(self, file_id: int, end_off: int, size: int) -> None:
        """滚动文件已读到 EOF：登记它在流中的结束偏移。"""
        with self._lock:
            self._conn.execute(
                "UPDATE files SET end_off=?, size=?, reaped=0 WHERE id=?",
                (end_off, size, file_id),
            )

    def mark_file_reaped(self, file_id: int) -> None:
        with self._lock:
            self._conn.execute("UPDATE files SET reaped=1 WHERE id=?", (file_id,))

    def update_file_path(self, file_id: int, path: str) -> None:
        """rename 滚动：inode 不变，只更新路径。"""
        with self._lock:
            self._conn.execute(
                "UPDATE files SET path=? WHERE id=?", (path, file_id)
            )

    def bind_file_start(self, file_id: int, start_off: int) -> None:
        """文件产出首个 chunk 时绑定流起点（此前为占位 -1）。"""
        with self._lock:
            self._conn.execute(
                "UPDATE files SET start_off=? WHERE id=? AND start_off=-1",
                (start_off, file_id),
            )

    def reset_file_read(self, file_id: int, start_off: int) -> None:
        """脏 read_pos 恢复：清零已读位置并解除 finished，等待从头重读。"""
        with self._lock:
            self._conn.execute(
                "UPDATE files SET read_pos=0, end_off=NULL, reaped=0, "
                "start_off=? WHERE id=?",
                (start_off, file_id),
            )
            self._conn.commit()

    def get_chunk(self, chunk_id: int) -> sqlite3.Row:
        with self._lock:
            return self._conn.execute(
                "SELECT * FROM chunks WHERE id=?", (chunk_id,)
            ).fetchone()

    # ------------------------------------------------------------- 写入路径

    def add_chunk(
        self,
        source: str,
        data: bytes,
        line_count: int,
        file_contribs: list[tuple[int, int]] | None = None,
    ) -> int:
        """原子落盘一个 chunk 并分配流偏移。data 必须是完整行拼接。

        ``file_contribs`` 是 ``(file_id, 该文件在本 chunk 中的字节数)``。
        chunk 插入、source.next_off 推进、各文件 read_pos 前进与起点绑定
        在**同一个事务**里提交：保证硬杀重启后"已落盘的 chunk"与"文件已读
        位置"始终一致，不会出现 read_pos 已提交而 chunk 没提交导致的重读。
        载荷仍按 临时文件->fsync->rename->fsync目录 的顺序先于 DB 提交落盘。
        """
        with self._lock:
            row = self._conn.execute(
                "SELECT next_off FROM sources WHERE name=?", (source,)
            ).fetchone()
            start_off = int(row["next_off"])
            end_off = start_off + len(data)
            cur = self._conn.execute(
                "INSERT INTO chunks(source, start_off, end_off, lines) "
                "VALUES(?,?,?,?)",
                (source, start_off, end_off, line_count),
            )
            chunk_id = int(cur.lastrowid)
            tmp = os.path.join(self.chunk_dir, f".{chunk_id}.tmp")
            with open(tmp, "wb") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
            os.rename(tmp, self._payload_path(chunk_id))
            self._fsync_dir(self.chunk_dir)

            self._conn.execute(
                "UPDATE sources SET next_off=? WHERE name=?", (end_off, source)
            )
            cursor = start_off
            for file_id, n in file_contribs or []:
                frow = self._conn.execute(
                    "SELECT start_off, read_pos FROM files WHERE id=?",
                    (file_id,),
                ).fetchone()
                if frow is None:
                    continue
                if int(frow["start_off"]) == UNBOUND:
                    self._conn.execute(
                        "UPDATE files SET start_off=? WHERE id=?",
                        (cursor, file_id),
                    )
                self._conn.execute(
                    "UPDATE files SET read_pos=read_pos+? WHERE id=?",
                    (n, file_id),
                )
                cursor += n
            # 校验贡献字节之和等于 chunk 长度（行对齐的前提下必然成立）
            if file_contribs:
                assert cursor == end_off, "文件贡献字节与 chunk 流区间不一致"
            self._conn.commit()
            return chunk_id

    def pending_bytes(self, source: str | None = None) -> int:
        with self._lock:
            if source is None:
                row = self._conn.execute(
                    "SELECT COALESCE(SUM(end_off-start_off),0) AS n "
                    "FROM chunks WHERE status='pending'"
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT COALESCE(SUM(end_off-start_off),0) AS n "
                    "FROM chunks WHERE status='pending' AND source=?",
                    (source,),
                ).fetchone()
            return int(row["n"])

    # ------------------------------------------------------------- 缺口表

    def _record_gap_locked(
        self, source: str, start_off: int, end_off: int, reason: str
    ) -> int:
        if end_off <= start_off:
            return -1
        cur = self._conn.execute(
            "INSERT INTO gaps(source, start_off, end_off, reason, recorded) "
            "VALUES(?,?,?,?,?)",
            (source, start_off, end_off, reason, time.time()),
        )
        return int(cur.lastrowid)

    def record_gap(
        self, source: str, start_off: int, end_off: int, reason: str
    ) -> int:
        with self._lock:
            gid = self._record_gap_locked(source, start_off, end_off, reason)
            self._conn.commit()
            return gid

    def gaps(self, include_acked: bool = True) -> list[sqlite3.Row]:
        with self._lock:
            sql = "SELECT * FROM gaps"
            if not include_acked:
                sql += " WHERE acked=0"
            sql += " ORDER BY source, start_off"
            return list(self._conn.execute(sql).fetchall())

    # ------------------------------------------------------------- 发送路径

    def next_sendable(
        self, source: str, cursor: int, max_bytes: int
    ) -> tuple[Batch | None, Gap | None, int]:
        """从 cursor 开始取下一个可发送对象。

        返回 ``(batch, gap, new_cursor)``：
        * 遇到缺口 -> (None, gap, 缺口后沿)；
        * 遇到数据 -> (batch, None, 本批前沿不变，由 ACK 推进)；
        * 没有东西（等待新数据）-> (None, None, cursor)。
        """
        with self._lock:
            src = self.get_source(source)
            if src is None:
                return None, None, cursor
            acked = int(src["acked_offset"])
            if cursor < acked:
                cursor = acked

            gap = self._conn.execute(
                "SELECT * FROM gaps WHERE source=? AND end_off>? "
                "ORDER BY start_off LIMIT 1",
                (source, cursor),
            ).fetchone()
            if gap is not None and int(gap["start_off"]) <= cursor:
                # cursor 落在缺口内部（理论上不该发生，兜底）或正顶着缺口
                return None, Gap(
                    source,
                    max(int(gap["start_off"]), cursor),
                    int(gap["end_off"]),
                    gap["reason"],
                ), int(gap["end_off"])

            chunk = self._conn.execute(
                "SELECT * FROM chunks WHERE source=? AND status='pending' "
                "AND end_off>? ORDER BY start_off LIMIT 1",
                (source, cursor),
            ).fetchone()
            if chunk is None:
                return None, None, cursor
            c_start, c_end = int(chunk["start_off"]), int(chunk["end_off"])
            if gap is not None and c_start >= int(gap["start_off"]):
                # 数据之前横亘着缺口
                return (
                    None,
                    Gap(source, int(gap["start_off"]), int(gap["end_off"]),
                        gap["reason"]),
                    int(gap["end_off"]),
                )
            skip = max(0, cursor - c_start)
            with open(self._payload_path(int(chunk["id"])), "rb") as fh:
                if skip:
                    fh.seek(skip)
                data = fh.read(max_bytes)
            if not data:
                return None, None, cursor
            # 只发完整行：截到最后一个 \n（载荷由完整行拼成，必定含 \n）
            nl = data.rfind(b"\n")
            if nl == -1:
                return None, None, cursor
            data = data[: nl + 1]
            return (
                Batch(
                    source=source,
                    chunk_id=int(chunk["id"]),
                    start_off=c_start + skip,
                    end_off=c_start + skip + len(data),
                    data=data,
                    chunk_end=c_end,
                ),
                None,
                cursor,
            )

    def apply_ack(self, source: str, offset: int) -> int:
        """处理累计 ACK，返回新的 acked_offset。"""
        with self._lock:
            src = self.get_source(source)
            if src is None:
                return offset
            new_acked = max(int(src["acked_offset"]), offset)
            if new_acked == int(src["acked_offset"]):
                return new_acked
            self._conn.execute(
                "UPDATE sources SET acked_offset=? WHERE name=?",
                (new_acked, source),
            )
            # 缺口被 ACK 覆盖（接收端已知晓）
            self._conn.execute(
                "UPDATE gaps SET acked=1 WHERE source=? AND end_off<=?",
                (source, new_acked),
            )
            # 完整覆盖的 chunk：两种策略都直接删除
            done = self._conn.execute(
                "SELECT id, start_off, end_off FROM chunks "
                "WHERE source=? AND end_off<=?",
                (source, new_acked),
            ).fetchall()
            for row in done:
                try:
                    os.unlink(self._payload_path(int(row["id"])))
                except FileNotFoundError:
                    pass
                self._conn.execute(
                    "DELETE FROM chunks WHERE id=?", (int(row["id"]),)
                )
            # byte 策略：跨在 ACK 上的 chunk 做前缀截断，立即回收已确认字节
            cross = self._conn.execute(
                "SELECT * FROM chunks WHERE source=? AND status='pending' "
                "AND start_off<? AND end_off>? ORDER BY start_off LIMIT 1",
                (source, new_acked, new_acked),
            ).fetchone()
            if cross is not None:
                # 必须用最新行：本事务前面的删除/更新可能已改变该 chunk 的
                # 起点，拿旧快照里的 start_off 去 trim 会错位，把已确认前缀
                # 重新写回载荷（等价于重发丢数据）
                fresh = self._conn.execute(
                    "SELECT * FROM chunks WHERE id=?", (int(cross["id"]),)
                ).fetchone()
                self._trim_chunk_locked(fresh, new_acked)
            self._conn.commit()
            return new_acked

    def _trim_chunk_locked(self, row: sqlite3.Row, cut_off: int) -> None:
        """把 chunk 的 [start_off, cut_off) 前缀从载荷中物理截掉。"""
        cid = int(row["id"])
        path = self._payload_path(cid)
        skip = cut_off - int(row["start_off"])
        with open(path, "rb") as fh:
            fh.seek(skip)
            tail = fh.read()
        tmp = os.path.join(self.chunk_dir, f".{cid}.trim")
        with open(tmp, "wb") as fh:
            fh.write(tail)
            fh.flush()
            os.fsync(fh.fileno())
        os.rename(tmp, path)
        self._fsync_dir(self.chunk_dir)
        # 行数按行重新统计（偏移都是行对齐的，切点必在 \n 后）
        lines = tail.count(b"\n")
        self._conn.execute(
            "UPDATE chunks SET start_off=?, lines=? WHERE id=?",
            (cut_off, lines, cid),
        )

    # ----------------------------------------------------- 配额与空间回收

    def enforce_quota(self, quota_bytes: int) -> list[Gap]:
        """spool 超配额时按 source 优先级淘汰，返回本次产生的缺口列表。

        优先级数字越小越重要；只动 pending chunk，绝不触碰已 ACK 的字节
        （那些由 apply_ack 回收）。当前打开的源文件由 agent 层负责保护，
        这里只处理 spool 内部。
        """
        produced: list[Gap] = []
        with self._lock:
            while self.pending_bytes() > quota_bytes:
                victim = self._conn.execute(
                    "SELECT c.* FROM chunks c JOIN sources s ON s.name=c.source "
                    "WHERE c.status='pending' "
                    "ORDER BY s.priority DESC, c.start_off ASC LIMIT 1"
                ).fetchone()
                if victim is None:
                    break
                cid = int(victim["id"])
                source = victim["source"]
                src = self.get_source(source)
                floor = int(src["acked_offset"])  # 已确认字节绝不淘汰
                v_start, v_end = (
                    int(victim["start_off"]),
                    int(victim["end_off"]),
                )
                if v_start < floor:
                    # 理论上 apply_ack 已处理；兜底跳过
                    self.apply_ack(source, floor)
                    continue

                if self.policy == "file":
                    gap_end = v_end
                    reason = "quota_evict_whole_chunk(file_policy)"
                    self._evict_chunk_locked(cid, v_start, gap_end, reason)
                else:
                    overflow = self.pending_bytes() - quota_bytes
                    gap_end = min(v_end, v_start + overflow)
                    # 行对齐：向回退到最后一个 \n 边界；至少淘汰一行
                    path = self._payload_path(cid)
                    with open(path, "rb") as fh:
                        head = fh.read(gap_end - v_start)
                    nl = head.rfind(b"\n")
                    if nl == -1:
                        gap_end = v_end  # 第一行就超长，整 chunk 淘汰
                    else:
                        gap_end = v_start + nl + 1
                    reason = "quota_evict_prefix(byte_policy)"
                    if gap_end >= v_end:
                        self._evict_chunk_locked(cid, v_start, v_end, reason)
                    else:
                        lost_lines = head[: gap_end - v_start].count(b"\n")
                        self._record_gap_locked(source, v_start, gap_end, reason)
                        self._trim_chunk_locked(victim, gap_end)
                        self.evicted_bytes += gap_end - v_start
                        self.evicted_lines += lost_lines
                produced.append(
                    Gap(
                        source,
                        v_start,
                        gap_end,
                        reason,
                    )
                )
            self._conn.commit()
        return produced

    def _evict_chunk_locked(
        self, cid: int, start_off: int, end_off: int, reason: str
    ) -> None:
        row = self._conn.execute(
            "SELECT source, lines FROM chunks WHERE id=?", (cid,)
        ).fetchone()
        self._record_gap_locked(row["source"], start_off, end_off, reason)
        try:
            os.unlink(self._payload_path(cid))
        except FileNotFoundError:
            pass
        self._conn.execute("DELETE FROM chunks WHERE id=?", (cid,))
        self.evicted_bytes += end_off - start_off
        self.evicted_lines += int(row["lines"])

    # ------------------------------------------------- 滚动源文件回收保护

    def reap_source_files(
        self,
        protected_paths: set[str],
        protected_inodes: set[int],
    ) -> list[str]:
        """回收已完全确认的滚动旧文件，返回被 unlink 的路径。

        安全条件（缺一不可）：
          1. 文件已读到 EOF（end_off 不为空）；
          2. 整个流区间都已 ACK；
          3. 路径/inode 不在"当前仍打开"保护名单里。
        """
        removed: list[str] = []
        with self._lock:
            for row in self._conn.execute(
                "SELECT f.* FROM files f JOIN sources s ON s.name=f.source "
                "WHERE f.reaped=0 AND f.end_off IS NOT NULL "
                "AND f.end_off <= s.acked_offset"
            ).fetchall():
                fid = int(row["id"])
                path, inode = row["path"], int(row["inode"])
                log_id = row["log_id"]
                if path in protected_paths or inode in protected_inodes:
                    # 不能误清已打开的旧文件：跳过
                    continue
                try:
                    st = os.stat(path)
                except FileNotFoundError:
                    # 记录路径已不存在。若同一 log_id 还有别的存活记录
                    # （典型：文件被 rename 成 .2/.3，路径更新有延迟），
                    # 绝不能把这个身份标记回收，否则会被重复登记
                    if log_id is not None and self._conn.execute(
                        "SELECT 1 FROM files WHERE source=? AND log_id=? "
                        "AND id<>? AND reaped=0 LIMIT 1",
                        (row["source"], log_id, fid),
                    ).fetchone():
                        continue
                    self.mark_file_reaped(fid)
                    continue
                if st.st_ino != inode:
                    # 路径已被别的文件复用，绝不能按旧记录删新文件
                    self.mark_file_reaped(fid)
                    continue
                os.unlink(path)
                self.mark_file_reaped(fid)
                self.reaped_files += 1
                removed.append(path)
            self._conn.commit()
        return removed

    def missing_file_gaps(self, existing_paths: set[str]) -> list[Gap]:
        """启动时发现已登记源文件消失：把未读区间记为缺口。

        start_off=-1 表示该文件从未贡献字节、未占用任何流偏移，直接收尾，
        不产生缺口。
        """
        out: list[Gap] = []
        with self._lock:
            for row in self._conn.execute(
                "SELECT * FROM files WHERE reaped=0 AND end_off IS NULL"
            ).fetchall():
                if row["path"] in existing_paths:
                    continue
                start_off = int(row["start_off"])
                if start_off < 0:
                    self._conn.execute(
                        "UPDATE files SET end_off=0, reaped=1 WHERE id=?",
                        (int(row["id"]),),
                    )
                    continue
                unread_start = start_off + int(row["read_pos"])
                unread_end = start_off + int(row["size"])
                if unread_end > unread_start:
                    self._record_gap_locked(
                        row["source"],
                        unread_start,
                        unread_end,
                        "source_file_vanished_before_read",
                    )
                    out.append(
                        Gap(
                            row["source"],
                            unread_start,
                            unread_end,
                            "source_file_vanished_before_read",
                        )
                    )
                self._conn.execute(
                    "UPDATE files SET end_off=?, reaped=1 WHERE id=?",
                    (max(unread_end, unread_start), int(row["id"])),
                )
            self._conn.commit()
        return out

    # ---------------------------------------------------------------- 统计

    def stats(self) -> dict[str, Any]:
        with self._lock:
            per_source = {}
            for row in self._conn.execute(
                "SELECT s.name, s.priority, s.next_off, s.acked_offset, "
                "COALESCE(SUM(CASE WHEN c.status='pending' "
                "THEN c.end_off-c.start_off ELSE 0 END),0) AS pending, "
                "COALESCE(SUM(CASE WHEN c.status='pending' THEN c.lines "
                "ELSE 0 END),0) AS pending_lines "
                "FROM sources s LEFT JOIN chunks c ON c.source=s.name "
                "GROUP BY s.name ORDER BY s.priority, s.name"
            ).fetchall():
                per_source[row["name"]] = {
                    "priority": int(row["priority"]),
                    "next_off": int(row["next_off"]),
                    "acked_offset": int(row["acked_offset"]),
                    "pending_bytes": int(row["pending"]),
                    "pending_lines": int(row["pending_lines"]),
                }
            gap_rows = self.gaps()
            gaps_by_source: dict[str, int] = {}
            gap_bytes = 0
            for g in gap_rows:
                gaps_by_source[g["source"]] = (
                    gaps_by_source.get(g["source"], 0) + 1
                )
                gap_bytes += int(g["end_off"]) - int(g["start_off"])
            unacked_gaps = int(
                self._conn.execute(
                    "SELECT COUNT(*) FROM gaps WHERE acked=0"
                ).fetchone()[0]
            )
            # 真正排空：每个 source 的已确认前沿追平流末端（数据 ACK 与缺口
            # ACK 都会推进 acked_offset），且没有任何未确认缺口。仅看
            # pending_bytes 不够——chunk 被整段淘汰只剩 GAP 时它就是 0，
            # 但 GAP 消息可能还没送达接收端。
            drained = (
                unacked_gaps == 0
                and all(
                    int(s["acked_offset"]) == int(s["next_off"])
                    for s in self.sources()
                )
            )
            return {
                "policy": self.policy,
                "pending_bytes": self.pending_bytes(),
                "unacked_gaps": unacked_gaps,
                "drained": drained,
                "evicted_bytes": self.evicted_bytes,
                "evicted_lines": self.evicted_lines,
                "reaped_source_files": self.reaped_files,
                "gap_count": len(gap_rows),
                "gap_bytes": gap_bytes,
                "gaps_per_source": gaps_by_source,
                "sources": per_source,
            }

    def dump_state(self) -> str:
        with self._lock:
            lines = ["== spool state =="]
            lines.append(
                f"policy={self.policy} pending_bytes={self.pending_bytes()} "
                f"evicted={self.evicted_bytes}B/{self.evicted_lines} lines "
                f"reaped_files={self.reaped_files}"
            )
            for s in self.sources():
                lines.append(
                    f"  source {s['name']} prio={s['priority']} "
                    f"next={s['next_off']} acked={s['acked_offset']} "
                    f"pending={self.pending_bytes(s['name'])}B"
                )
            for f in self.files():
                lines.append(
                    f"  file id={f['id']} src={f['source']} "
                    f"inode={f['inode']} read={f['read_pos']}/{f['size']} "
                    f"stream=[{f['start_off']},{f['end_off']}) "
                    f"reaped={f['reaped']} path={f['path']}"
                )
            for c in self._conn.execute(
                "SELECT * FROM chunks ORDER BY source, start_off"
            ).fetchall():
                lines.append(
                    f"  chunk id={c['id']} src={c['source']} "
                    f"[{c['start_off']},{c['end_off']}) "
                    f"lines={c['lines']} status={c['status']}"
                )
            for g in self.gaps():
                lines.append(
                    f"  GAP src={g['source']} [{g['start_off']},"
                    f"{g['end_off']}) reason={g['reason']} acked={g['acked']}"
                )
            return "\n".join(lines)

    def export_json(self, path: str) -> None:
        with self._lock:
            payload = {
                "stats": self.stats(),
                "gaps": [dict(g) for g in self.gaps()],
                "files": [dict(f) for f in self.files()],
            }
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2, ensure_ascii=False)
