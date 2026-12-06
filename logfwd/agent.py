"""日志代理 agent：读源文件 -> 持久化 spool -> 分批 TCP 发送 -> ACK 回收。

核心不变量
==========
1. 每个 source 一条单调字节流，流偏移**只在 chunk 落盘时**由 spool 分配，
   严格等于已进入 spool 的字节数（spool.sources.next_off）。文件在产出
   第一个 chunk 时才绑定流起点；还没贡献过字节的文件 start_off 为 -1。
2. inode 是文件的唯一身份。writer 的 rename 滚动（.log -> .1 -> .2）只改
   路径不改 inode，agent 不会重新登记，只更新 DB 里的路径。
3. agent 始终持有每个已登记文件的打开 fd；rename/unlink 都不影响读取，
   直到该文件的流区间全部 ACK 才关 fd，关 fd 之后才允许 unlink。
4. reap 只删 DB 中"读尽且全确认"且不在打开保护名单里的路径，unlink 前
   复核 inode，防止路径被复用误删新文件。

线程模型
========
* 主线程（reader loop）：扫描 inode、按行读取、滚动处理、chunk 落盘、
  配额淘汰、已确认旧文件回收。
* sender 线程：单连接多路复用，round-robin 各 source，同步请求-应答；
  断线重连并把游标重置回 DB 已确认偏移（at-least-once 重发）。
"""

from __future__ import annotations

import argparse
import base64
import glob
import json
import os
import signal
import socket
import threading
import time
from dataclasses import dataclass, field

from logfwd.protocol import FrameReader, send_msg
from logfwd.spool import UNBOUND, Batch, Gap, Spool


@dataclass
class SourceConfig:
    name: str
    dir: str
    file_name: str
    priority: int

    @property
    def base_path(self) -> str:
        return os.path.join(self.dir, self.file_name)

    def rotated_paths(self) -> list[tuple[int, str]]:
        """返回 (序号, 路径)，序号越大越旧（.3 旧于 .1），旧的排前面。"""
        out = []
        for p in glob.glob(self.base_path + ".*"):
            suffix = p.rsplit(".", 1)[-1]
            if suffix.isdigit():
                out.append((int(suffix), p))
        out.sort(reverse=True)
        return out


@dataclass
class FileEntry:
    file_id: int
    inode: int
    path: str
    log_id: str | None = None  # writer 身份头里的唯一 file_id（权威身份）
    header_len: int = 0  # 身份头字节数，读取时跳过
    start_off: int = UNBOUND  # 首个 chunk 落盘后绑定
    read_pos: int = 0  # 已进入 spool 的字节数（相对业务起点，不含头）
    size: int = 0
    finished: bool = False  # 滚动文件已读到 EOF

    def stream_end(self) -> int | None:
        if self.start_off == UNBOUND:
            return None
        return self.start_off + self.read_pos


def read_log_header(fh) -> tuple[str | None, int]:
    """读取并解析 writer 的身份头，返回 (log_id, 头字节数)。

    头行形如 ``# logfwd-file-id=<name>-<pid>-<serial>\\n``。读取后文件
    游标停在业务数据起点；不是头行则回退到 0。
    """
    fh.seek(0)
    first = fh.readline()
    marker = b"# logfwd-file-id="
    if first.startswith(marker):
        log_id = first[len(marker):].strip().decode("ascii", "replace")
        return log_id, len(first)
    fh.seek(0)
    return None, 0


@dataclass
class SourceState:
    cfg: SourceConfig
    # 时间顺序：旧 -> 新，最后一个是当前正在写的文件
    queue: list[FileEntry] = field(default_factory=list)
    # 以 DB file_id 为键的打开 fd（不用 inode 作键，避免 inode 回收撞号）
    open_fds: dict[int, object] = field(default_factory=dict)
    # 仍然活着的 writer 唯一身份集合；同一 log_id 任意时刻最多一个 entry
    live_log_ids: set[str] = field(default_factory=set)
    partial: bytes = b""  # 跨 read 的半行（只可能属于当前正在读的文件）
    partial_file: int | None = None
    pending: bytearray = field(default_factory=bytearray)
    pending_lines: int = 0
    pending_contrib: dict[int, int] = field(default_factory=dict)

    def entry(self, log_id: str | None) -> FileEntry | None:
        if log_id is None:
            return None
        for e in self.queue:
            if e.log_id == log_id:
                return e
        return None


class Agent:
    def __init__(
        self,
        sources: list[SourceConfig],
        receiver_host: str,
        receiver_port: int,
        db_path: str,
        spool_dir: str,
        policy: str,
        quota_bytes: int,
        chunk_bytes: int,
        batch_bytes: int,
        tick: float,
        stats_path: str | None,
        agent_id: str,
    ) -> None:
        self.sources = {s.name: s for s in sources}
        self.states: dict[str, SourceState] = {
            s.name: SourceState(s) for s in sources
        }
        self.spool = Spool(db_path, spool_dir, policy)
        for s in sources:
            self.spool.register_source(s.name, s.priority)
        self.host, self.port = receiver_host, receiver_port
        self.quota = quota_bytes
        self.chunk_bytes = chunk_bytes
        self.batch_bytes = batch_bytes
        self.tick = tick
        self.stats_path = stats_path
        self.agent_id = agent_id
        self.stop_event = threading.Event()
        self._cursors: dict[str, int] = {}
        self.sender_errors = 0
        self.reconnects = 0
        self.batches_sent = 0
        self.gaps_sent = 0

    # ============================================================ 启动恢复

    def startup_scan(self) -> None:
        """重启后重建 fd 队列；已登记但磁盘上消失的文件按未读区间记缺口。"""
        existing: set[str] = set()
        for st in self.states.values():
            for _, p in st.cfg.rotated_paths():
                existing.add(p)
            if os.path.exists(st.cfg.base_path):
                existing.add(st.cfg.base_path)
        for gap in self.spool.missing_file_gaps(existing):
            print(
                f"[startup] 源文件丢失，记缺口 {gap.source} "
                f"[{gap.start_off},{gap.end_off}) {gap.reason}",
                flush=True,
            )

        for name, st in self.states.items():
            src_row = self.spool.get_source(name)
            self._cursors[name] = int(src_row["acked_offset"])
            # 含已 reap 的全部历史身份：用于幂等再发现，避免把早已读到 EOF
            # 的滚动文件在新滚动名下当成新文件从头重读、整文件重复入库。
            known: dict[str, dict] = {}
            for f in self.spool.files(name):
                if not f["log_id"]:
                    continue
                known.setdefault(str(f["log_id"]), dict(f))

            disk: list[tuple[int, str]] = list(st.cfg.rotated_paths())
            if os.path.exists(st.cfg.base_path):
                disk.append((0, st.cfg.base_path))
            for _suffix, path in disk:
                try:
                    stat = os.stat(path)
                    fh = open(path, "rb")
                except FileNotFoundError:
                    continue
                log_id, header_len = read_log_header(fh)
                if log_id and log_id in st.live_log_ids:
                    fh.close()
                    continue
                rec = known.get(log_id) if log_id else None
                if rec is not None and rec["end_off"] is not None:
                    # 该身份此前已完整读到 EOF：幂等跳过，仅校正路径。
                    if rec["path"] != path:
                        self.spool.update_file_path(int(rec["id"]), path)
                    fh.close()
                    continue
                if rec is not None:
                    file_id = int(rec["id"])
                    start_off = int(rec["start_off"])
                    read_pos = int(rec["read_pos"])
                    header_len = int(rec["header_len"])
                    if rec["path"] != path:
                        self.spool.update_file_path(file_id, path)
                    # 健全性：硬杀 + inode 复用可能留下超过物理大小的脏
                    # read_pos。业务字节数 = 物理大小 - 身份头；越界则归零，
                    # 从头重读，spool 的偏移去重保证不产生重复流数据
                    business_size = stat.st_size - header_len
                    if read_pos > business_size:
                        print(
                            f"[startup] {name} read_pos={read_pos} 越界"
                            f"(业务大小={business_size})，归零重读 {path}",
                            flush=True,
                        )
                        read_pos = 0
                        self.spool.reset_file_read(file_id, start_off)
                    fh.seek(header_len + read_pos)
                    self.spool.mark_file_read(file_id, read_pos, stat.st_size)
                    finished = (
                        rec["end_off"] is not None
                        or header_len + read_pos >= stat.st_size
                    )
                    if finished and rec["end_off"] is None and start_off >= 0:
                        self.spool.mark_file_finished(
                            file_id, start_off + read_pos, stat.st_size
                        )
                else:
                    file_id = self.spool.register_file(
                        name, path, stat.st_ino, UNBOUND,
                        log_id=log_id, header_len=header_len,
                    )
                    start_off, read_pos, finished = UNBOUND, 0, False
                st.open_fds[file_id] = fh
                if log_id:
                    st.live_log_ids.add(log_id)
                st.queue.append(
                    FileEntry(
                        file_id=file_id,
                        inode=stat.st_ino,
                        path=path,
                        log_id=log_id,
                        header_len=header_len,
                        start_off=start_off,
                        read_pos=read_pos,
                        size=stat.st_size,
                        finished=finished,
                    )
                )
            if not st.queue:
                print(f"[startup] {name}: 暂无日志文件，等待生成", flush=True)

    # ============================================================ 滚动检测

    def _detect_rotation(self, st: SourceState) -> None:
        if not st.queue:
            if os.path.exists(st.cfg.base_path):
                self._adopt_current(st)
            return
        current = st.queue[-1]
        try:
            stat = os.stat(st.cfg.base_path)
        except FileNotFoundError:
            return
        if stat.st_ino == current.inode:
            # 同一文件仍在写：身份头不变，仅刷新真实大小
            current.size = stat.st_size
            return

        # inode 变了 => 滚动。旧 fd 仍有效；先 flush，pending 不跨文件
        if st.pending:
            self._flush_pending(st)

        # 1) 磁盘上的滚动文件：按 log_id 对账路径或登记新身份
        for _suffix, path in st.cfg.rotated_paths():
            try:
                rs = os.stat(path)
                # 同 _open_and_register：stat 与 open 间存在 rename/unlink
                # 的 TOCTOU 窗口，打开失败则跳过，下一 tick 重新 glob。
                with open(path, "rb") as probe:
                    log_id, _ = read_log_header(probe)
            except FileNotFoundError:
                continue
            entry = st.entry(log_id)
            if entry is not None:
                if entry.path != path:
                    entry.path = path
                    self.spool.update_file_path(entry.file_id, path)
                continue
            if log_id and log_id in st.live_log_ids:
                continue
            self._adopt_rotated(st, path, rs)

        # 2) 打开新的当前文件
        self._adopt_current(st)

    def _adopt_current(self, st: SourceState) -> None:
        path = st.cfg.base_path
        entry = self._open_and_register(st, path, rotate=True)
        if entry is not None:
            print(
                f"[rotate] {st.cfg.name}: 新当前文件 log_id={entry.log_id}",
                flush=True,
            )

    def _adopt_rotated(
        self, st: SourceState, path: str, stat: os.stat_result | None = None
    ) -> FileEntry | None:
        return self._open_and_register(st, path, rotate=False)

    def _open_and_register(
        self, st: SourceState, path: str, rotate: bool
    ) -> FileEntry | None:
        """打开文件、解析身份头、按 log_id 登记并构造 FileEntry。

        已是活着的 log_id 则幂等返回 None；新文件返回新 entry。fd 以 DB
        file_id 为键，游标跳过身份头。
        """
        try:
            stat = os.stat(path)
            # 滚动很快时，stat 与 open 之间文件可能已被 rename/unlink
            # （TOCTOU）。这里打开失败就放弃本轮，下一 tick 重新 glob 会在
            # 新滚动名下再发现它；绝不能让一次 FileNotFoundError 杀掉读线程。
            fh = open(path, "rb")
        except FileNotFoundError:
            return None
        log_id, header_len = read_log_header(fh)
        if log_id and log_id in st.live_log_ids:
            fh.close()
            return None
        # 幂等再发现：该身份若早已读到 EOF（end_off 已绑定，含已被按陈旧
        # 路径标记 reap 的情形），绝不从头重读——否则整文件内容会作为新的
        # 流字节重复入库。仅刷新路径，fd 直接关掉，不进入读取队列。
        if log_id is not None:
            any_rec = self.spool.get_any_file_by_log_id(st.cfg.name, log_id)
        else:
            any_rec = None
        if any_rec is not None and any_rec["end_off"] is not None:
            if any_rec["path"] != path:
                self.spool.update_file_path(int(any_rec["id"]), path)
            fh.close()
            return None
        rec = (
            self.spool.get_file_by_log_id(st.cfg.name, log_id)
            if log_id else None
        )
        if rec is not None:
            file_id = int(rec["id"])
            start_off = int(rec["start_off"])
            read_pos = int(rec["read_pos"])
            header_len = int(rec["header_len"])
            if rec["path"] != path:
                self.spool.update_file_path(file_id, path)
            fh.seek(header_len + read_pos)
        else:
            file_id = self.spool.register_file(
                st.cfg.name, path, stat.st_ino, UNBOUND,
                log_id=log_id, header_len=header_len,
            )
            start_off, read_pos = UNBOUND, 0
        st.open_fds[file_id] = fh
        if log_id:
            st.live_log_ids.add(log_id)
        entry = FileEntry(
            file_id=file_id,
            inode=stat.st_ino,
            path=path,
            log_id=log_id,
            header_len=header_len,
            start_off=start_off,
            read_pos=read_pos,
            size=stat.st_size,
        )
        if rotate:
            st.queue.append(entry)
        else:
            st.queue.insert(len(st.queue) - 1 if st.queue else 0, entry)
        return entry

    # ============================================================ 读取循环

    def read_tick(self) -> None:
        for name, st in self.states.items():
            self._detect_rotation(st)
            budget = self.chunk_bytes * 2
            for idx, entry in enumerate(st.queue):
                is_last = idx == len(st.queue) - 1
                fh = st.open_fds.get(entry.file_id)
                if fh is None:
                    continue
                consumed = 0
                while consumed < budget:
                    chunk = fh.read(min(65536, budget - consumed))
                    if not chunk:
                        break
                    consumed += len(chunk)
                    try:
                        entry.size = os.fstat(fh.fileno()).st_size
                    except OSError:
                        pass
                    self._absorb_bytes(st, entry, chunk)
                    if len(st.pending) >= self.chunk_bytes:
                        self._flush_pending(st)
                if consumed == 0 and not is_last and not st.partial:
                    self._mark_finished(st, entry, fh)
            if st.pending:
                self._flush_pending(st)
            self.spool.enforce_quota(self.quota)
        self._close_acked_fds()
        self._reap()

    def _mark_finished(self, st: SourceState, entry: FileEntry, fh) -> None:
        if entry.finished:
            return
        try:
            entry.size = os.fstat(fh.fileno()).st_size
        except OSError:
            pass
        entry.finished = True
        stream_end = entry.stream_end()
        # 没贡献过字节的空文件：流区间为空，记录一个零宽占位即可
        end_off = stream_end if stream_end is not None else entry.start_off
        self.spool.mark_file_finished(entry.file_id, end_off, entry.size)

    def _absorb_bytes(
        self, st: SourceState, entry: FileEntry, data: bytes
    ) -> None:
        buf = st.partial + data if st.partial_file == entry.file_id else data
        st.partial = b""
        st.partial_file = entry.file_id
        nl = buf.rfind(b"\n")
        if nl == -1:
            st.partial = buf
            st.partial_file = entry.file_id
            return
        complete, tail = buf[: nl + 1], buf[nl + 1 :]
        st.partial = tail
        st.partial_file = entry.file_id if tail else None
        st.pending.extend(complete)
        st.pending_lines += complete.count(b"\n")
        st.pending_contrib[entry.file_id] = (
            st.pending_contrib.get(entry.file_id, 0) + len(complete)
        )

    def _flush_pending(self, st: SourceState) -> None:
        if not st.pending:
            return
        data = bytes(st.pending)
        lines = st.pending_lines
        # 原子提交：chunk 落盘 + 各文件 read_pos 推进在同一事务，
        # 硬杀重启不会出现"位置已记但数据未落盘"的重读
        contribs = list(st.pending_contrib.items())
        chunk_id = self.spool.add_chunk(
            st.cfg.name, data, lines, contribs
        )
        chunk = self.spool.get_chunk(chunk_id)
        c_start, c_end = int(chunk["start_off"]), int(chunk["end_off"])
        live = {e.file_id: e for e in st.queue}
        cursor = c_start
        for file_id, n in contribs:
            entry = live.get(file_id)
            if entry is None:
                cursor += n
                continue
            if entry.start_off == UNBOUND:
                entry.start_off = cursor
            entry.read_pos += n
            cursor += n
        assert cursor == c_end, "pending 贡献字节与 chunk 流区间不一致"
        st.pending.clear()
        st.pending_lines = 0
        st.pending_contrib.clear()

    def _close_acked_fds(self) -> None:
        """流区间全部 ACK 的滚动文件：关 fd（之后才允许 unlink）。"""
        for name, st in self.states.items():
            acked = int(self.spool.get_source(name)["acked_offset"])
            for entry in list(st.queue[:-1]):
                if not entry.finished or entry.start_off == UNBOUND:
                    continue
                if entry.stream_end() <= acked:
                    fh = st.open_fds.pop(entry.file_id, None)
                    if fh is not None:
                        fh.close()
                    if entry.log_id:
                        st.live_log_ids.discard(entry.log_id)
                    st.queue.remove(entry)

    def _reap(self) -> None:
        # 保护名单：仍打开（在队列里）的路径与 inode 一律不删
        protected_paths: set[str] = set()
        protected_inodes: set[int] = set()
        for st in self.states.values():
            for entry in st.queue:
                protected_paths.add(entry.path)
                protected_inodes.add(entry.inode)
        removed = self.spool.reap_source_files(
            protected_paths, protected_inodes
        )
        for p in removed:
            print(f"[reap] 回收已确认旧文件: {p}", flush=True)

    def run(self) -> int:
        signal.signal(signal.SIGTERM, lambda *_: self.stop_event.set())
        signal.signal(signal.SIGINT, lambda *_: self.stop_event.set())
        self.startup_scan()

        sender = threading.Thread(target=self._sender_loop, daemon=True)
        sender.start()

        last_stats = 0.0
        while not self.stop_event.is_set():
            self.read_tick()
            now = time.time()
            if self.stats_path and now - last_stats > 1.0:
                self._write_stats()
                last_stats = now
            self.stop_event.wait(self.tick)

        # 优雅停机：完整行全部落盘（半行留给源文件，重启后继续）
        for st in self.states.values():
            self._flush_pending(st)
        self._write_stats()
        sender.join(timeout=10)
        self.spool.close()
        return 0

    # ============================================================ 发送线程

    def _sender_loop(self) -> None:
        backoff = 0.2
        while not self.stop_event.is_set():
            try:
                self._connect_and_pump()
                backoff = 0.2
            except (ConnectionError, OSError) as exc:
                self.sender_errors += 1
                if self.sender_errors <= 5 or self.sender_errors % 20 == 0:
                    print(
                        f"[sender] 连接问题: {exc}，{backoff:.1f}s 后重连",
                        flush=True,
                    )
            # 断线后游标一律回退到已确认偏移，保证 at-least-once
            for name in self.sources:
                self._cursors[name] = int(
                    self.spool.get_source(name)["acked_offset"]
                )
            self.stop_event.wait(backoff)
            backoff = min(backoff * 1.5, 3.0)

    def _connect_and_pump(self) -> None:
        with socket.create_connection(
            (self.host, self.port), timeout=5
        ) as sock:
            sock.settimeout(10)
            reader = FrameReader(sock)
            send_msg(sock, {"t": "HELLO", "agent": self.agent_id})
            hello = reader.read()
            if not hello or hello.get("t") != "HELLO_ACK":
                raise ConnectionError("握手失败")
            self.reconnects += 1
            while not self.stop_event.is_set():
                if not self._pump_round(sock, reader):
                    self.stop_event.wait(0.1)

    def _pump_round(self, sock: socket.socket, reader: FrameReader) -> bool:
        worked = False
        for name in list(self.sources):
            if self.stop_event.is_set():
                break
            cursor = self._cursors.get(name, 0)
            batch, gap, new_cursor = self.spool.next_sendable(
                name, cursor, self.batch_bytes
            )
            if gap is not None:
                send_msg(
                    sock,
                    {
                        "t": "GAP",
                        "source": name,
                        "start_off": gap.start_off,
                        "end_off": gap.end_off,
                        "reason": gap.reason,
                    },
                )
                ack = self._read_ack(reader, name)
                self.spool.apply_ack(name, ack)
                self._cursors[name] = ack
                self.gaps_sent += 1
                worked = True
                continue
            if batch is None:
                self._cursors[name] = new_cursor
                continue
            send_msg(
                sock,
                {
                    "t": "BATCH",
                    "source": name,
                    "chunk_id": batch.chunk_id,
                    "start_off": batch.start_off,
                    "end_off": batch.end_off,
                    "data": base64.b64encode(batch.data).decode("ascii"),
                },
            )
            ack = self._read_ack(reader, name)
            self.spool.apply_ack(name, ack)
            self._cursors[name] = ack
            self.batches_sent += 1
            worked = True
        return worked

    def _read_ack(self, reader: FrameReader, name: str) -> int:
        msg = reader.read()
        if not msg or msg.get("t") != "ACK" or msg.get("source") != name:
            raise ConnectionError(f"等待 {name} 的 ACK 失败")
        return int(msg["offset"])

    # ================================================================ 统计

    def _write_stats(self) -> None:
        if not self.stats_path:
            return
        stats = self.spool.stats()
        stats.update(
            {
                "agent_id": self.agent_id,
                "reconnects": self.reconnects,
                "sender_errors": self.sender_errors,
                "batches_sent": self.batches_sent,
                "gaps_sent": self.gaps_sent,
                "ts": time.time(),
            }
        )
        tmp = self.stats_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(stats, fh, indent=2, ensure_ascii=False)
        os.rename(tmp, self.stats_path)


def _parse_source(spec: str) -> SourceConfig:
    kv = {}
    for part in spec.split(","):
        k, v = part.split("=", 1)
        kv[k.strip()] = v.strip()
    return SourceConfig(
        name=kv["name"],
        dir=kv["dir"],
        file_name=kv.get("file", f"{kv['name']}.log"),
        priority=int(kv.get("priority", "10")),
    )


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="logfwd 日志代理")
    p.add_argument(
        "--source",
        action="append",
        required=True,
        help="name=svcA,dir=/path,priority=1,file=svcA.log（可重复）",
    )
    p.add_argument("--receiver-host", default="127.0.0.1")
    p.add_argument("--receiver-port", type=int, required=True)
    p.add_argument("--db", required=True)
    p.add_argument("--spool-dir", required=True)
    p.add_argument("--policy", choices=["file", "byte"], required=True)
    p.add_argument("--quota-bytes", type=int, required=True)
    p.add_argument("--chunk-bytes", type=int, default=16 * 1024)
    p.add_argument("--batch-bytes", type=int, default=8 * 1024)
    p.add_argument("--tick", type=float, default=0.1)
    p.add_argument("--stats", default=None)
    p.add_argument("--agent-id", default="agent-1")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    agent = Agent(
        sources=[_parse_source(s) for s in args.source],
        receiver_host=args.receiver_host,
        receiver_port=args.receiver_port,
        db_path=args.db,
        spool_dir=args.spool_dir,
        policy=args.policy,
        quota_bytes=args.quota_bytes,
        chunk_bytes=args.chunk_bytes,
        batch_bytes=args.batch_bytes,
        tick=args.tick,
        stats_path=args.stats,
        agent_id=args.agent_id,
    )
    return agent.run()


if __name__ == "__main__":
    raise SystemExit(main())
