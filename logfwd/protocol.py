"""TCP 线路协议：4 字节魔数 + 4 字节大端长度 + JSON 载荷。

载荷是一条消息 dict，类型由 ``t`` 字段区分：

  HELLO  agent -> receiver，握手，声明 agent 标识
  BATCH  agent -> receiver，携带一个 source 的一段连续字节（若干整行）
  GAP    agent -> receiver，声明某 source 一段永远无法送达的字节区间
  ACK    receiver -> agent，对某 source 的累计确认（含 GAP 已确认的字节）
  BYE    优雅关闭通知
"""

from __future__ import annotations

import json
import socket
from typing import Any

MAGIC = b"LFW1"
MAX_FRAME = 16 * 1024 * 1024  # 16 MiB 上限，防止畸形长度撑爆内存


def send_msg(sock: socket.socket, msg: dict[str, Any]) -> None:
    """发送一条消息（阻塞直到全部写出去或抛异常）。"""
    payload = json.dumps(msg, ensure_ascii=False).encode("utf-8")
    if len(payload) > MAX_FRAME:
        raise ValueError(f"frame too large: {len(payload)} bytes")
    sock.sendall(MAGIC + len(payload).to_bytes(4, "big") + payload)


class FrameReader:
    """从流式 socket 上逐条读取完整帧。"""

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._buf = bytearray()

    def read(self) -> dict[str, Any] | None:
        """返回下一条消息；对端正常关闭且缓冲为空时返回 None。"""
        while True:
            msg = self._try_extract()
            if msg is not False:  # dict 或 None
                return msg  # type: ignore[return-value]
            chunk = self._sock.recv(65536)
            if not chunk:
                if self._buf:
                    raise ConnectionError("peer closed mid-frame")
                return None
            self._buf.extend(chunk)

    def _try_extract(self) -> dict[str, Any] | bool:
        if len(self._buf) < 8:
            return False
        if self._buf[:4] != MAGIC:
            raise ConnectionError("bad magic — 端口上跑的不是 logfwd 协议")
        length = int.from_bytes(self._buf[4:8], "big")
        if length > MAX_FRAME:
            raise ConnectionError(f"frame too large: {length}")
        if len(self._buf) < 8 + length:
            return False
        payload = bytes(self._buf[8 : 8 + length])
        del self._buf[: 8 + length]
        return json.loads(payload.decode("utf-8"))
