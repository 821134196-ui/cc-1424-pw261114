"""TCP 接收端：按 source 维护连续偏移，落盘消息并持久化状态。

语义
----
* 每个 source 一条字节流，接收端记录 ``next_offset``（已连续接收的前沿）。
* BATCH 起始偏移等于 next_offset 才追加；小于则说明是重发，做重叠去重；
  大于则中间存在缺口，接收端自己也记一条 receiver_jump 事件（用于对账，
  正常情况下 agent 的 GAP 消息会先到，把 next_offset 推过去）。
* GAP 消息把接收端的 next_offset 推过缺口区间，同时写 gaps 记录。
* ACK 按累计前沿返回。状态每次推进都 fsync 落库，接收端自身重启后
  可以继续校验连续性。
* flaky 模式：按确定性计划断开连接（drop 若干个连接 / 定时下线），
  模拟真实接收端重启、网络中断。
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import signal
import socket
import sqlite3
import threading
import time
from datetime import datetime, timezone

from logfwd.protocol import FrameReader, send_msg

SCHEMA = """
CREATE TABLE IF NOT EXISTS sources (
    name        TEXT PRIMARY KEY,
    next_offset INTEGER NOT NULL DEFAULT 0,
    bytes_recv  INTEGER NOT NULL DEFAULT 0,
    lines_recv  INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS gaps (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    source    TEXT NOT NULL,
    start_off INTEGER NOT NULL,
    end_off   INTEGER NOT NULL,
    reason    TEXT NOT NULL,
    recorded  REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at REAL NOT NULL,
    kind TEXT NOT NULL,
    detail TEXT NOT NULL
);
"""


class Receiver:
    def __init__(
        self,
        host: str,
        port: int,
        out_dir: str,
        flaky: bool,
        drop_connections: int,
        drop_interval: float,
        offline_windows: str | None,
    ) -> None:
        self.host, self.port = host, port
        self.out_dir = out_dir
        self.msg_dir = os.path.join(out_dir, "messages")
        os.makedirs(self.msg_dir, exist_ok=True)
        self.db_path = os.path.join(out_dir, "receiver.db")
        self.flaky = flaky
        self.drop_connections = drop_connections
        self.drop_interval = drop_interval
        # 离线窗口：相对启动时刻的 (start,end) 秒列表
        self.offline_windows = self._parse_windows(offline_windows)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.executescript(SCHEMA)
        self._conn.commit()
        self._fhs: dict[str, object] = {}
        self._stop = threading.Event()
        self.start_time = time.monotonic()
        self.connections_handled = 0
        self.connections_dropped = 0
        self.batches = 0
        self.dup_batches = 0

    @staticmethod
    def _parse_windows(spec: str | None) -> list[tuple[float, float]]:
        if not spec:
            return []
        out = []
        for part in spec.split(","):
            a, b = part.split("-")
            out.append((float(a), float(b)))
        return out

    # ------------------------------------------------------------- 持久化

    def _source_row(self, source: str) -> sqlite3.Row:
        row = self._conn.execute(
            "SELECT * FROM sources WHERE name=?", (source,)
        ).fetchone()
        if row is None:
            self._conn.execute(
                "INSERT INTO sources(name) VALUES(?)", (source,)
            )
            self._conn.commit()
            row = self._conn.execute(
                "SELECT * FROM sources WHERE name=?", (source,)
            ).fetchone()
        return row  # type: ignore[return-value]

    def _event(self, kind: str, detail: dict) -> None:
        self._conn.execute(
            "INSERT INTO events(at, kind, detail) VALUES(?,?,?)",
            (time.time(), kind, json.dumps(detail, ensure_ascii=False)),
        )

    def _msg_fh(self, source: str):
        fh = self._fhs.get(source)
        if fh is None:
            fh = open(os.path.join(self.msg_dir, f"{source}.log"), "ab", 0)
            self._fhs[source] = fh
        return fh

    # --------------------------------------------------------- 消息处理

    def handle_batch(self, msg: dict) -> int:
        """处理 BATCH，返回应当 ACK 的累计偏移。"""
        source = msg["source"]
        start = int(msg["start_off"])
        end = int(msg["end_off"])
        data = base64.b64decode(msg["data"])
        with self._lock:
            row = self._source_row(source)
            nxt = int(row["next_offset"])
            if end <= nxt:
                # 完全重复（重发），不写盘，前沿不变
                self.dup_batches += 1
                self._event(
                    "dup_batch",
                    {"source": source, "start": start, "end": end},
                )
                self._conn.commit()
                return nxt
            if start < nxt < end:
                # 部分重叠：只写没接收过的后缀
                skip = nxt - start
                data = data[skip:]
                start = nxt
                self.dup_batches += 1
                self._event(
                    "partial_dup_batch",
                    {"source": source, "skip": skip},
                )
            elif start > nxt:
                # 中间有洞：agent 应先发 GAP；记录接收端视角的跳跃
                self._event(
                    "receiver_jump",
                    {
                        "source": source,
                        "expected": nxt,
                        "got_start": start,
                    },
                )
                self._conn.execute(
                    "INSERT INTO gaps(source, start_off, end_off, reason, recorded)"
                    " VALUES(?,?,?,?,?)",
                    (source, nxt, start, "receiver_jump", time.time()),
                )
            fh = self._msg_fh(source)
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
            lines = data.count(b"\n")
            self._conn.execute(
                "UPDATE sources SET next_offset=?, bytes_recv=bytes_recv+?, "
                "lines_recv=lines_recv+? WHERE name=?",
                (end, len(data), lines, source),
            )
            self.batches += 1
            self._conn.commit()
            return end

    def handle_gap(self, msg: dict) -> int:
        source = msg["source"]
        start, end = int(msg["start_off"]), int(msg["end_off"])
        reason = msg.get("reason", "agent_gap")
        with self._lock:
            row = self._source_row(source)
            nxt = int(row["next_offset"])
            if end <= nxt:
                return nxt
            if start < nxt:
                start = nxt
            self._conn.execute(
                "INSERT INTO gaps(source, start_off, end_off, reason, recorded)"
                " VALUES(?,?,?,?,?)",
                (source, start, end, reason, time.time()),
            )
            # 在消息文件里留一行人类可读的缺口标记
            fh = self._msg_fh(source)
            marker = (
                f"# GAP [{start},{end}) reason={reason} "
                f"at={datetime.now(timezone.utc).isoformat()}\n"
            ).encode("ascii")
            fh.write(marker)
            fh.flush()
            os.fsync(fh.fileno())
            self._conn.execute(
                "UPDATE sources SET next_offset=? WHERE name=?", (end, source)
            )
            self._conn.commit()
            return end

    # ------------------------------------------------------------- flaky

    def _in_offline_window(self) -> bool:
        t = time.monotonic() - self.start_time
        return any(a <= t < b for a, b in self.offline_windows)

    def _should_drop(self, conn_index: int) -> bool:
        if not self.flaky:
            return False
        if self._in_offline_window():
            return True
        if self.drop_connections > 0:
            return conn_index % self.drop_interval == 0 and conn_index > 0
        return False

    # --------------------------------------------------------------- 服务

    def serve(self) -> None:
        signal.signal(signal.SIGTERM, lambda *_: self._stop.set())
        signal.signal(signal.SIGINT, lambda *_: self._stop.set())
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.port))
        srv.listen(8)
        srv.settimeout(0.5)
        print(
            json.dumps(
                {
                    "event": "receiver_listening",
                    "host": self.host,
                    "port": self.port,
                    "flaky": self.flaky,
                    "out_dir": self.out_dir,
                }
            ),
            flush=True,
        )
        while not self._stop.is_set():
            if self._in_offline_window():
                # 离线窗口：不 accept，模拟进程/网络不可用
                time.sleep(0.2)
                continue
            try:
                conn, addr = srv.accept()
            except socket.timeout:
                continue
            self.connections_handled += 1
            idx = self.connections_handled
            drop_this = self._should_drop(idx)
            threading.Thread(
                target=self._serve_conn,
                args=(conn, addr, idx, drop_this),
                daemon=True,
            ).start()
        srv.close()
        self._shutdown()

    def _serve_conn(
        self,
        conn: socket.socket,
        addr: tuple,
        conn_index: int,
        drop_this: bool,
    ) -> None:
        reader = FrameReader(conn)
        conn.settimeout(2.0)
        try:
            while not self._stop.is_set():
                if self._in_offline_window():
                    raise ConnectionError("entered offline window")
                try:
                    msg = reader.read()
                except socket.timeout:
                    continue
                if msg is None:
                    return
                t = msg.get("t")
                if t == "HELLO":
                    self._event(
                        "hello",
                        {"conn": conn_index, "agent": msg.get("agent")},
                    )
                    with self._lock:
                        self._conn.commit()
                    send_msg(conn, {"t": "HELLO_ACK", "ok": True})
                elif t == "BATCH":
                    ack_off = self.handle_batch(msg)
                    send_msg(
                        conn,
                        {
                            "t": "ACK",
                            "source": msg["source"],
                            "offset": ack_off,
                        },
                    )
                    if drop_this and self.flaky:
                        # 处理完若干批后制造一次"断线"：不发 RST 之外的特殊
                        # 处理，直接 close，agent 会重连并重发未确认部分
                        self.connections_dropped += 1
                        self._event(
                            "forced_drop",
                            {"conn": conn_index, "after_batch": True},
                        )
                        return
                elif t == "GAP":
                    ack_off = self.handle_gap(msg)
                    send_msg(
                        conn,
                        {
                            "t": "ACK",
                            "source": msg["source"],
                            "offset": ack_off,
                        },
                    )
                elif t == "BYE":
                    send_msg(conn, {"t": "BYE_ACK"})
                    return
        except (ConnectionError, OSError, BrokenPipeError) as exc:
            self._event("conn_error", {"conn": conn_index, "err": str(exc)})
            with self._lock:
                self._conn.commit()
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _shutdown(self) -> None:
        with self._lock:
            summary = {
                "event": "receiver_shutdown",
                "connections_handled": self.connections_handled,
                "connections_dropped": self.connections_dropped,
                "batches": self.batches,
                "dup_batches": self.dup_batches,
                "sources": [
                    dict(r)
                    for r in self._conn.execute(
                        "SELECT * FROM sources"
                    ).fetchall()
                ],
                "gaps": [
                    dict(r)
                    for r in self._conn.execute(
                        "SELECT * FROM gaps ORDER BY source, start_off"
                    ).fetchall()
                ],
            }
            self._event("shutdown", summary)
            self._conn.commit()
            for fh in self._fhs.values():
                fh.flush()
                os.fsync(fh.fileno())
                fh.close()
            self._conn.close()
        with open(os.path.join(self.out_dir, "receiver.summary.json"), "w") as fh:
            json.dump(summary, fh, indent=2, ensure_ascii=False)
        print(json.dumps(summary), flush=True)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="logfwd 接收端")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--out-dir", required=True)
    p.add_argument("--flaky", action="store_true")
    p.add_argument(
        "--drop-connections",
        type=int,
        default=0,
        help="每 N 个连接强制断开 1 个（0 表示不用这种方式）",
    )
    p.add_argument("--drop-interval", type=int, default=3)
    p.add_argument(
        "--offline-windows",
        default=None,
        help="相对启动秒的离线窗口，如 5-8,20-23",
    )
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    rc = Receiver(
        host=args.host,
        port=args.port,
        out_dir=args.out_dir,
        flaky=args.flaky,
        drop_connections=args.drop_connections,
        drop_interval=args.drop_interval,
        offline_windows=args.offline_windows,
    )
    rc.serve()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
