"""端到端对比实验驱动（真实进程，不打桩）。

剧本
====
场景 A —— 连续性基线（byte 策略，配额充足，不产生淘汰）
  3 个真实 writer（高/中/低优先级，各自按大小滚动）+ flaky receiver
  （定时离线窗口 + 周期性强制断连）+ agent。期间：
    * receiver 重启（SIGTERM 后拉起，验证接收端自身持久化）；
    * agent 重启（SIGKILL 硬杀后拉起，验证 spool 续传与消息连续性）；
    * 外部 unlink 一个 agent 仍打开的滚动旧文件（验证 fd 保护，数据不丢）。
  结束后排空 -> verify 必须全 PASS。

场景 B —— 空间受限：file 策略 vs byte 策略
  同样的 writer/滚动/断线剧本，spool 配额调小到必然触发淘汰。两种策略用
  相同种子各跑一遍，对比：
    * 淘汰字节数 / 行数（file 按整 chunk 丢，byte 只丢前缀）；
    * 缺口在优先级上的分布（高优先级源应零缺口）；
    * 排空后的 verify 结果（缺口必须被 receiver 知晓并闭合流）。

所有产物落在 runs/<时间戳>/ 下，脚本自身在项目根目录之外不放任何依赖。
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

from logfwd.verify import verify

ROOT = Path(__file__).resolve().parent.parent
PY = sys.executable

SOURCES = [
    # name, priority, 每行速率
    ("svcHigh", 1, 60.0),
    ("svcMid", 5, 80.0),
    ("svcLow", 9, 100.0),
]


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@dataclass
class Proc:
    name: str
    popen: subprocess.Popen
    log_path: str

    def alive(self) -> bool:
        return self.popen.poll() is None

    def terminate(self, timeout: float = 8.0) -> int:
        if not self.alive():
            return int(self.popen.returncode or 0)
        self.popen.terminate()
        try:
            return int(self.popen.wait(timeout=timeout))
        except subprocess.TimeoutExpired:
            self.popen.kill()
            return int(self.popen.wait(timeout=5))

    def kill(self) -> int:
        if not self.alive():
            return int(self.popen.returncode or 0)
        self.popen.kill()
        return int(self.popen.wait(timeout=5))


class Harness:
    def __init__(self, run_dir: Path, label: str) -> None:
        self.dir = run_dir / label
        self.log_dir = self.dir / "logs"
        self.recv_dir = self.dir / "receiver"
        self.spool_dir = self.dir / "spool"
        for d in (self.log_dir, self.recv_dir, self.spool_dir):
            d.mkdir(parents=True, exist_ok=True)
        self.procs: list[Proc] = []
        self.port = free_port()
        self.events: list[dict] = []

    def log(self, msg: str) -> None:
        line = f"[{time.strftime('%H:%M:%S')}] {msg}"
        print(line, flush=True)
        self.events.append({"at": time.time(), "msg": msg})

    def _start(self, name: str, argv: list[str], out_name: str) -> Proc:
        log_path = self.dir / out_name
        fh = open(log_path, "ab", buffering=0)
        p = subprocess.Popen(
            argv,
            cwd=str(ROOT),
            stdout=fh,
            stderr=subprocess.STDOUT,
        )
        proc = Proc(name, p, str(log_path))
        self.procs.append(proc)
        return proc

    def start_writers(
        self, duration: float, rotate_bytes: int, keep: int, seed: int
    ) -> None:
        for name, prio, rate in SOURCES:
            self._start(
                f"writer-{name}",
                [
                    PY, "-I", str(ROOT / "run_writer.py"),
                    "--out-dir", str(self.log_dir),
                    "--name", name,
                    "--rate", str(rate),
                    "--rotate-bytes", str(rotate_bytes),
                    "--keep", str(keep),
                    "--duration", str(duration),
                    "--seed", str(seed + prio),
                ],
                f"writer-{name}.out",
            )

    def start_receiver(self, flaky: bool, offline: str | None,
                       drop: int = 3) -> Proc:
        argv = [
            PY, "-I", str(ROOT / "run_receiver.py"),
            "--host", "127.0.0.1", "--port", str(self.port),
            "--out-dir", str(self.recv_dir),
        ]
        if flaky:
            argv += ["--flaky", "--drop-connections", "1",
                     "--drop-interval", str(drop)]
        if offline:
            argv += ["--offline-windows", offline]
        return self._start("receiver", argv, "receiver.out")

    def start_agent(self, policy: str, quota: int,
                    chunk: int, batch: int) -> Proc:
        argv = [
            PY, "-I", str(ROOT / "run_agent.py"),
            "--receiver-host", "127.0.0.1", "--receiver-port", str(self.port),
            "--db", str(self.dir / "agent.db"),
            "--spool-dir", str(self.spool_dir),
            "--policy", policy,
            "--quota-bytes", str(quota),
            "--chunk-bytes", str(chunk),
            "--batch-bytes", str(batch),
            "--tick", "0.05",
            "--stats", str(self.dir / "agent.stats.json"),
            "--agent-id", f"agent-{policy}",
        ]
        for name, prio, _ in SOURCES:
            argv += [
                "--source",
                f"name={name},dir={self.log_dir},priority={prio},"
                f"file={name}.log",
            ]
        return self._start("agent", argv, "agent.out")

    def get(self, name: str) -> Proc:
        return next(p for p in self.procs if p.name == name)

    def stop_all(self) -> None:
        for p in reversed(self.procs):
            if p.alive():
                p.terminate()
        time.sleep(0.5)
        for p in self.procs:
            if p.alive():
                p.kill()

    def snapshot_spool(self, label: str) -> dict:
        stats_path = self.dir / "agent.stats.json"
        if stats_path.exists():
            data = json.loads(stats_path.read_text())
        else:
            data = {}
        snap = {"label": label, "at": time.time(), "stats": data}
        with open(self.dir / f"snapshot-{label}.json", "w") as fh:
            json.dump(snap, fh, indent=2, ensure_ascii=False)
        return snap

    def external_unlink_rotated(self) -> str | None:
        """模拟外部清理：删掉一个滚动旧文件（agent 可能仍持有 fd）。"""
        candidates = sorted(self.log_dir.glob("svcLow.log.*"))
        for c in candidates:
            try:
                c.unlink()
                self.log(f"外部 unlink 滚动文件: {c.name}")
                return str(c)
            except FileNotFoundError:
                continue
        return None

    def run_verify(self, label: str) -> dict:
        out_json = self.dir / f"verify-{label}.json"
        summary, reports = verify(
            str(self.log_dir),
            str(self.dir / "agent.db"),
            str(self.recv_dir),
            [s[0] for s in SOURCES],
        )
        out_json.write_text(json.dumps(summary, indent=2, ensure_ascii=False))
        for r in reports:
            self.log(
                f"verify[{label}] {r.source}: "
                f"{'PASS' if r.ok else 'FAIL'} "
                f"written={r.written_lines} recv={r.received_lines} "
                f"dup={r.duplicate_seq_lines} "
                f"gaps(agent/recv)={r.gap_count_agent}/{r.gap_count_receiver} "
                f"end={r.stream_end_agent}/{r.stream_end_receiver}"
            )
            for prob in r.problems:
                self.log(f"    ! {prob}")
        return summary


# ================================================================ 场景 A

def scenario_a(base: Path) -> dict:
    h = Harness(base, "A_continuity")
    duration = 30.0
    try:
        h.log("场景A 启动：writer/receiver(flaky)/agent")
        h.start_writers(duration, rotate_bytes=24 * 1024, keep=3, seed=42)
        h.start_receiver(flaky=True, offline="8-11,20-22")
        time.sleep(1.0)
        h.start_agent(policy="byte", quota=4 * 1024 * 1024,
                      chunk=8 * 1024, batch=4 * 1024)

        time.sleep(6)
        h.snapshot_spool("t06")

        # 1) 外部 unlink 滚动旧文件，验证 fd 保护
        time.sleep(2)
        h.external_unlink_rotated()
        h.snapshot_spool("after_unlink")

        # 2) receiver 重启
        time.sleep(4)
        h.log("重启 receiver（SIGTERM）")
        h.get("receiver").terminate()
        time.sleep(2)
        h.start_receiver(flaky=True, offline=None)
        time.sleep(4)
        h.snapshot_spool("after_receiver_restart")

        # 3) agent 硬杀重启（spool 持久化续传）
        h.log("硬杀 agent（SIGKILL）后重启")
        h.get("agent").kill()
        time.sleep(2)
        h.start_agent(policy="byte", quota=4 * 1024 * 1024,
                      chunk=8 * 1024, batch=4 * 1024)
        time.sleep(6)
        h.snapshot_spool("after_agent_restart")

        # 等 writer 自然结束
        h.log("等待 writer 结束")
        for name, _, _ in SOURCES:
            p = h.get(f"writer-{name}")
            try:
                p.popen.wait(timeout=duration + 10)
            except subprocess.TimeoutExpired:
                p.kill()

        h.log("排空 spool（最多 20s）")
        _drain(h, timeout=20.0)
        summary = h.run_verify("final")
        return summary
    finally:
        h.stop_all()


# ================================================================ 场景 B

def scenario_b(base: Path, policy: str) -> dict:
    label = f"B_pressure_{policy}"
    h = Harness(base, label)
    duration = 30.0
    quota = 48 * 1024  # 小配额：积压必然超限
    try:
        h.log(f"场景B/{policy} 启动（quota={quota}B）")
        h.start_writers(duration, rotate_bytes=16 * 1024, keep=2, seed=7)
        h.start_receiver(flaky=True, offline="6-12,18-21")
        time.sleep(1.0)
        h.start_agent(policy=policy, quota=quota,
                      chunk=8 * 1024, batch=4 * 1024)

        timeline = [4, 8, 12, 16, 20, 24, 28]
        prev = 0
        for t in timeline:
            time.sleep(t - prev)
            prev = t
            snap = h.snapshot_spool(f"t{t:02d}")
            st = snap["stats"]
            h.log(
                f"  t={t}s pending={st.get('pending_bytes')}B "
                f"evicted={st.get('evicted_bytes')}B/"
                f"{st.get('evicted_lines')}行 gaps={st.get('gap_count')} "
                f"reaped={st.get('reaped_source_files')}"
            )

        for name, _, _ in SOURCES:
            p = h.get(f"writer-{name}")
            try:
                p.popen.wait(timeout=duration + 10)
            except subprocess.TimeoutExpired:
                p.kill()

        h.log(f"场景B/{policy} 排空 spool（最多 35s）")
        _drain(h, timeout=35.0)
        summary = h.run_verify("final")
        # 附带 spool 统计，便于两种策略横向对比
        stats_path = h.dir / "agent.stats.json"
        if stats_path.exists():
            summary["spool_stats"] = json.loads(stats_path.read_text())
        (h.dir / "summary.json").write_text(
            json.dumps(summary, indent=2, ensure_ascii=False)
        )
        return summary
    finally:
        h.stop_all()


def _drain(h: Harness, timeout: float) -> None:
    """等到真正排空：每个 source 的 acked 追平 next，且无未确认缺口。

    不能只看 pending_bytes——chunk 被整段淘汰、spool 里只剩 GAP 时
    pending_bytes 就是 0，但 GAP 消息可能还没送达，此时结束会误判成功。
    """
    deadline = time.monotonic() + timeout
    last = -1
    while time.monotonic() < deadline:
        stats_path = h.dir / "agent.stats.json"
        if not stats_path.exists():
            time.sleep(0.3)
            continue
        st = json.loads(stats_path.read_text())
        if "drained" in st:
            done = bool(st["drained"])
        else:  # 兼容旧 stats
            done = (
                st.get("pending_bytes", -1) == 0
                and st.get("unacked_gaps", 0) == 0
            )
        if done:
            h.log("spool 已排空（数据与缺口全部确认）")
            return
        pending = st.get("pending_bytes", -1)
        if pending != last:
            h.log(
                f"  排空中 pending={pending}B "
                f"unacked_gaps={st.get('unacked_gaps')}"
            )
            last = pending
        time.sleep(0.5)
    h.log("警告：排空超时，仍有积压（verify 会如实报告）")


# ================================================================ 入口

def compare(summaries: dict[str, dict], out_path: Path) -> None:
    lines = ["", "=" * 72, "file 策略 vs byte 策略 对比", "=" * 72]
    rows = []
    for policy in ("file", "byte"):
        s = summaries.get(policy, {})
        sp = s.get("spool_stats", {})
        rows.append(
            {
                "policy": policy,
                "evicted_bytes": sp.get("evicted_bytes"),
                "evicted_lines": sp.get("evicted_lines"),
                "gap_count": sp.get("gap_count"),
                "gap_bytes": sp.get("gap_bytes"),
                "gaps_per_source": sp.get("gaps_per_source"),
                "reaped_source_files": sp.get("reaped_source_files"),
                "all_ok": s.get("all_ok"),
            }
        )
    lines.append(json.dumps(rows, indent=2, ensure_ascii=False))
    text = "\n".join(lines)
    print(text)
    out_path.write_text(text + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="logfwd 端到端演示")
    p.add_argument("--out", default=None, help="运行目录；默认 runs/<时间戳>")
    p.add_argument(
        "--only",
        choices=["A", "B", "all"],
        default="all",
    )
    args = p.parse_args(argv)

    base = Path(args.out) if args.out else (
        ROOT / "runs" / time.strftime("%Y%m%d-%H%M%S")
    )
    base.mkdir(parents=True, exist_ok=True)
    results: dict[str, dict] = {}

    if args.only in ("A", "all"):
        results["A"] = scenario_a(base)
    if args.only in ("B", "all"):
        for policy in ("file", "byte"):
            results[policy] = scenario_b(base, policy)
        compare(
            {"file": results["file"], "byte": results["byte"]},
            base / "comparison.txt",
        )

    (base / "results.json").write_text(
        json.dumps(results, indent=2, ensure_ascii=False)
    )
    ok_a = results.get("A", {}).get("all_ok", True)
    ok_b = all(
        results.get(pol, {}).get("all_ok", False)
        for pol in ("file", "byte")
        if pol in results
    )
    print("\n最终结论:",
          "全部 PASS" if (ok_a and ok_b) else "存在 FAIL，见各 verify-*.json")
    print("产物目录:", base)
    return 0 if (ok_a and ok_b) else 1


if __name__ == "__main__":
    raise SystemExit(main())
