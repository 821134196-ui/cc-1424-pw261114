"""集成测试：agent 硬杀重启 + receiver 重启后的消息连续性。

用真实子进程跑 writer/receiver/agent，中途 SIGKILL agent、重启 receiver，
最后 verify 必须 PASS（字节流全覆盖、零重复 seq、缺口全部确认）。

运行：python3 -I tests/test_restart.py
"""
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PY = sys.executable
sys.path.insert(0, str(ROOT))

from logfwd.verify import verify  # noqa: E402


def _start(script: str, d: Path, out: str, *args: str) -> subprocess.Popen:
    fh = open(d / out, "ab", buffering=0)
    return subprocess.Popen(
        [PY, "-I", str(ROOT / script), *args],
        cwd=str(ROOT), stdout=fh, stderr=subprocess.STDOUT,
    )


class RestartContinuityTest(unittest.TestCase):
    def setUp(self) -> None:
        self.d = Path(tempfile.mkdtemp(prefix="lfw-restart-"))
        for sub in ("logs", "recv", "spool"):
            (self.d / sub).mkdir()
        self.port = 19350
        self.procs: list[subprocess.Popen] = []

    def tearDown(self) -> None:
        for p in self.procs:
            if p.poll() is None:
                p.terminate()
        time.sleep(1)
        for p in self.procs:
            if p.poll() is None:
                p.kill()
        shutil.rmtree(self.d, ignore_errors=True)

    def _writer(self, duration: float) -> subprocess.Popen:
        p = _start(
            "run_writer.py", self.d, "writer.out",
            "--out-dir", str(self.d / "logs"), "--name", "svcA",
            "--rate", "120", "--rotate-bytes", "3000", "--keep", "3",
            "--duration", str(duration), "--seed", "11",
        )
        self.procs.append(p)
        return p

    def _receiver(self, flaky: bool = False) -> subprocess.Popen:
        args = [
            "--host", "127.0.0.1", "--port", str(self.port),
            "--out-dir", str(self.d / "recv"),
        ]
        if flaky:
            args += ["--flaky", "--drop-connections", "1",
                     "--drop-interval", "2"]
        p = _start("run_receiver.py", self.d, "recv.out", *args)
        self.procs.append(p)
        return p

    def _agent(self, policy: str) -> subprocess.Popen:
        p = _start(
            "run_agent.py", self.d, "agent.out",
            "--source",
            f"name=svcA,dir={self.d/'logs'},priority=1,file=svcA.log",
            "--receiver-host", "127.0.0.1",
            "--receiver-port", str(self.port),
            "--db", str(self.d / "agent.db"),
            "--spool-dir", str(self.d / "spool"),
            "--policy", policy, "--quota-bytes", "1048576",
            "--chunk-bytes", "2048", "--batch-bytes", "1024",
            "--stats", str(self.d / "agent.stats"),
        )
        self.procs.append(p)
        return p

    def _wait_port_free(self, timeout: float = 8.0) -> None:
        """等 receiver 真正退出、端口释放，避免新旧实例短暂重叠。"""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(0.2)
                if s.connect_ex(("127.0.0.1", self.port)) != 0:
                    return
            time.sleep(0.15)
        raise RuntimeError("receiver 端口未按预期释放")

    def _wait_port_listening(self, timeout: float = 8.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(0.2)
                if s.connect_ex(("127.0.0.1", self.port)) == 0:
                    return
            time.sleep(0.15)
        raise RuntimeError("receiver 未在超时内监听")

    def _drain(self, timeout: float = 45.0) -> None:
        deadline = time.monotonic() + timeout
        stats = self.d / "agent.stats"
        while time.monotonic() < deadline:
            if stats.exists():
                import json
                st = json.loads(stats.read_text())
                # 真正排空：acked 追平 next 且无未确认缺口（不能只看
                # pending_bytes，只剩 GAP 时它为 0 但消息可能未送达）。
                if "drained" in st:
                    done = bool(st["drained"])
                else:
                    done = (
                        st.get("pending_bytes") == 0
                        and st.get("unacked_gaps", 0) == 0
                    )
                if done:
                    return
            time.sleep(0.4)
        self.fail("spool 未能在超时前排空")

    def _assert_verify_pass(self) -> None:
        summary, reports = verify(
            str(self.d / "logs"),
            str(self.d / "agent.db"),
            str(self.d / "recv"),
            ["svcA"],
        )
        self.assertTrue(summary["all_ok"], msg=summary)
        rep = reports[0]
        self.assertEqual(rep.duplicate_seq_lines, 0)
        self.assertTrue(rep.coverage_ok)
        self.assertTrue(rep.all_gaps_acked)

    def test_agent_sigkill_restart_byte_policy(self) -> None:
        writer = self._writer(duration=14)
        self._receiver(flaky=True)
        self._wait_port_listening()
        agent = self._agent("byte")
        time.sleep(5)
        agent.kill()  # 硬杀：不 flush、不走优雅停机
        agent.wait()
        time.sleep(1.5)
        agent2 = self._agent("byte")  # 同 db/spool 重启续传
        writer.wait(timeout=25)  # 等生产端结束，drain 不再与写入赛跑
        # 硬杀 + flaky 接收端的恢复最严苛（重连退避 + 全量重发），给足余量
        self._drain(timeout=45.0)
        agent2.terminate()
        time.sleep(1)
        self._assert_verify_pass()

    def test_receiver_restart_does_not_lose_data(self) -> None:
        writer = self._writer(duration=12)
        recv = self._receiver()
        self._wait_port_listening()
        self._agent("file")
        time.sleep(4)
        recv.terminate()  # receiver 优雅重启，状态持久化
        recv.wait()
        self._wait_port_free()
        time.sleep(0.3)
        self._receiver()
        self._wait_port_listening()
        writer.wait(timeout=20)  # 等生产端结束再排空，避免与写入赛跑
        self._drain()
        self._assert_verify_pass()

    def test_rotation_during_receiver_outage_no_duplicate_bytes(self) -> None:
        """回归：receiver 断线窗口内日志快速滚动、ACK 积压，恢复后 ACK 突增，
        已读尽的滚动文件在更老滚动名下被再次扫到时不得整文件重复入库。"""
        writer = self._writer(duration=16)
        recv = self._receiver()
        self._wait_port_listening()
        self._agent("file")
        # 连续两次较长的 receiver 下线，制造大量未确认滚动 + 恢复后 ACK 突增
        for _ in range(2):
            time.sleep(3)
            recv.terminate()
            recv.wait()
            self._wait_port_free()
            time.sleep(1.5)  # 下线期间 writer 持续滚动，agent 持有旧 fd
            recv = self._receiver()
            self._wait_port_listening()
        writer.wait(timeout=25)  # 等生产端结束再排空
        self._drain()
        self._assert_verify_pass()

    def test_external_unlink_of_open_rotated_file(self) -> None:
        writer = self._writer(duration=12)
        self._receiver()
        self._wait_port_listening()
        agent = self._agent("byte")
        # 等到至少出现一个滚动旧文件再做外部 unlink
        deadline = time.monotonic() + 8
        rotated = []
        while time.monotonic() < deadline:
            rotated = sorted((self.d / "logs").glob("svcA.log.*"))
            if rotated:
                break
            time.sleep(0.3)
        self.assertTrue(rotated, "应当已经发生滚动")
        victim = rotated[0]
        os.unlink(victim)
        writer.wait(timeout=20)  # 等生产端结束再排空
        self._drain()
        agent.terminate()
        time.sleep(1)
        self._assert_verify_pass()


if __name__ == "__main__":
    unittest.main(verbosity=2)
