#!/usr/bin/env python3
"""快速冒烟：两种策略各跑一轮真实 writer/receiver/agent 并 verify。"""
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PY = sys.executable


def run(policy: str, port: int, root: Path) -> int:
    d = root / policy
    if d.exists():
        shutil.rmtree(d)
    for sub in ("logs", "recv", "spool"):
        (d / sub).mkdir(parents=True)
    procs = []

    def start(script: str, *args: str, out: str) -> subprocess.Popen:
        fh = open(d / out, "ab", buffering=0)
        p = subprocess.Popen(
            [PY, "-I", str(ROOT / script), *args],
            cwd=str(ROOT), stdout=fh, stderr=subprocess.STDOUT,
        )
        procs.append(p)
        return p

    start("run_writer.py",
          "--out-dir", str(d / "logs"), "--name", "svcA",
          "--rate", "150", "--rotate-bytes", "8192", "--keep", "2",
          "--duration", "6", "--seed", "3", out="writer.out")
    time.sleep(0.4)
    start("run_receiver.py",
          "--host", "127.0.0.1", "--port", str(port),
          "--out-dir", str(d / "recv"),
          "--flaky", "--drop-connections", "1", "--drop-interval", "2",
          out="recv.out")
    time.sleep(0.6)
    start("run_agent.py",
          "--source",
          f"name=svcA,dir={d/'logs'},priority=1,file=svcA.log",
          "--receiver-host", "127.0.0.1", "--receiver-port", str(port),
          "--db", str(d / "agent.db"),
          "--spool-dir", str(d / "spool"),
          "--policy", policy, "--quota-bytes", "1048576",
          "--chunk-bytes", "4096", "--batch-bytes", "2048",
          "--stats", str(d / "agent.stats"), out="agent.out")
    time.sleep(6 + 4)
    for p in procs:
        if p.poll() is None:
            p.terminate()
    time.sleep(2)
    for p in procs:
        if p.poll() is None:
            p.kill()
    r = subprocess.run(
        [PY, "-I", str(ROOT / "run_verify.py"),
         "--log-dir", str(d / "logs"),
         "--spool-db", str(d / "agent.db"),
         "--receiver-dir", str(d / "recv"),
         "--source", "svcA"],
        cwd=str(ROOT), capture_output=True, text=True,
    )
    print(r.stdout)
    if r.returncode != 0:
        print("STDERR/agent tail:")
        print((d / "agent.out").read_text()[-2000:])
    return r.returncode


if __name__ == "__main__":
    base = Path("/tmp/lf-smoke3")
    rc = 0
    for i, policy in enumerate(("byte", "file")):
        rc |= run(policy, 19200 + i, base)
    sys.exit(rc)
