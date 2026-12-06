"""真实日志进程：持续写带全局序号的日志行，按文件大小滚动。

行格式（单行，ASCII，固定可解析）::

    2026-12-06T10:00:00.123456 seq=00000042 source=svcA hello\n

滚动方式与 logrotate copytruncate 之外的常规做法一致：关闭当前文件，
改名成 ``<base>.1``（旧 .1 -> .2 ...），再开新的同名文件。这样 writer
不依赖代理，代理靠 inode 识别滚动。

只保留 ``--keep`` 个滚动文件；更老的滚动文件由 writer 自己 unlink
（模拟真实磁盘空间约束），代理若还持有 fd，数据仍然可读。
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone


class LogWriter:
    def __init__(
        self,
        out_dir: str,
        name: str,
        rate_per_sec: float,
        rotate_bytes: int,
        keep: int,
        duration: float | None,
        jitter: float,
        seed: int,
    ) -> None:
        self.name = name
        self.dir = out_dir
        self.base = os.path.join(out_dir, f"{name}.log")
        self.rate = rate_per_sec
        self.rotate_bytes = rotate_bytes
        self.keep = keep
        self.duration = duration
        self.jitter = jitter
        self.seed = seed
        self.seq = 0
        self.bytes_written = 0
        self.rotations = 0
        self.file_serial = 0
        self._fh = None
        self._stop = False
        self._rng_state = seed or int(time.time() * 1e6) & 0xFFFFFFFF

    # 简单确定性 LCG，不依赖全局 random（多个 writer 各自独立）
    def _rand(self) -> float:
        self._rng_state = (1103515245 * self._rng_state + 12345) & 0x7FFFFFFF
        return self._rng_state / 0x7FFFFFFF

    def _open_new(self) -> None:
        self._fh = open(self.base, "ab", buffering=0)
        if os.fstat(self._fh.fileno()).st_size == 0:
            # 唯一身份头：agent 据此识别文件生命周期，不依赖会被 OS 回收的
            # inode。该头行会被 agent 识别并剥离，不进入业务字节流。
            self.file_serial += 1
            header = (
                f"# logfwd-file-id={self.name}-"
                f"{os.getpid()}-{self.file_serial}\n"
            ).encode("ascii")
            self._fh.write(header)
            self._fh.flush()
            os.fsync(self._fh.fileno())

    def _rotate(self) -> None:
        assert self._fh is not None
        self._fh.close()
        # .(keep-1) 及更老的删除；其余依次后移
        oldest = f"{self.base}.{self.keep}"
        if os.path.exists(oldest):
            os.unlink(oldest)
        for i in range(self.keep - 1, 0, -1):
            src = f"{self.base}.{i}"
            dst = f"{self.base}.{i + 1}"
            if os.path.exists(src):
                os.rename(src, dst)
        os.rename(self.base, f"{self.base}.1")
        self._open_new()
        self.rotations += 1

    def run(self) -> int:
        os.makedirs(self.dir, exist_ok=True)
        # 恢复序号：启动时若当前文件存在，扫描最后一条 seq，保证重启后续号
        self._recover_seq()
        self._open_new()

        signal.signal(signal.SIGTERM, self._on_signal)
        signal.signal(signal.SIGINT, self._on_signal)

        interval = 1.0 / self.rate if self.rate > 0 else 0
        start = time.monotonic()
        next_tick = start
        while not self._stop:
            now = time.monotonic()
            if self.duration is not None and now - start >= self.duration:
                break
            ts = datetime.now(timezone.utc).isoformat()
            # 轻微抖动：模拟真实业务日志的不均匀到达
            payload = f"event-{self.seq % 1000:04d}"
            line = (
                f"{ts} seq={self.seq:012d} source={self.name} "
                f"rnd={self._rand():.6f} {payload}\n"
            ).encode("ascii")
            if (
                self.rotate_bytes
                and os.fstat(self._fh.fileno()).st_size + len(line)
                > self.rotate_bytes
            ):
                self._rotate()
            self._fh.write(line)
            self._fh.flush()
            os.fsync(self._fh.fileno())
            self.seq += 1
            self.bytes_written += len(line)
            if self.jitter:
                time.sleep(interval * (0.5 + self._rand() * jitter))
            else:
                next_tick += interval
                sleep_for = next_tick - time.monotonic()
                if sleep_for > 0:
                    time.sleep(sleep_for)
                else:
                    next_tick = time.monotonic()
        self._shutdown()
        return 0

    def _recover_seq(self) -> None:
        if not os.path.exists(self.base):
            return
        last = -1
        with open(self.base, "rb") as fh:
            for raw in fh:
                try:
                    text = raw.decode("ascii")
                    marker = "seq="
                    i = text.index(marker) + len(marker)
                    last = max(last, int(text[i : i + 12]))
                except (ValueError, UnicodeDecodeError):
                    continue
        if last >= 0:
            self.seq = last + 1

    def _on_signal(self, signum: int, frame: object) -> None:
        self._stop = True

    def _shutdown(self) -> None:
        if self._fh is not None:
            self._fh.flush()
            os.fsync(self._fh.fileno())
            self._fh.close()
        stats = {
            "name": self.name,
            "lines_written": self.seq,
            "bytes_written": self.bytes_written,
            "rotations": self.rotations,
            "stopped_at": datetime.now(timezone.utc).isoformat(),
        }
        with open(os.path.join(self.dir, f"{self.name}.stats.json"), "w") as fh:
            json.dump(stats, fh, indent=2)
        print(json.dumps(stats), file=sys.stderr)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="可滚动的真实日志进程")
    p.add_argument("--out-dir", required=True)
    p.add_argument("--name", required=True, help="日志源名字")
    p.add_argument("--rate", type=float, default=100.0, help="每秒行数")
    p.add_argument("--rotate-bytes", type=int, default=64 * 1024)
    p.add_argument("--keep", type=int, default=2, help="保留几个滚动旧文件")
    p.add_argument("--duration", type=float, default=None, help="秒；不给则一直跑")
    p.add_argument("--jitter", type=float, default=0.0, help="0~1 的速率抖动")
    p.add_argument("--seed", type=int, default=0)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    writer = LogWriter(
        out_dir=args.out_dir,
        name=args.name,
        rate_per_sec=args.rate,
        rotate_bytes=args.rotate_bytes,
        keep=args.keep,
        duration=args.duration,
        jitter=args.jitter,
        seed=args.seed,
    )
    return writer.run()


if __name__ == "__main__":
    raise SystemExit(main())
