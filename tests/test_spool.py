"""spool 单元测试：两种回收策略、ACK 截断、缺口记账、重启孤儿对账。

运行：python3 -I tests/test_spool.py
"""
import os
import shutil
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from logfwd.spool import Spool  # noqa: E402


def line(n: int) -> bytes:
    return f"seq={n:012d}\n".encode("ascii")


class SpoolTestBase(unittest.TestCase):
    policy = "byte"

    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="lfw-test-")
        self.db = os.path.join(self.tmp, "s.db")
        self.dir = os.path.join(self.tmp, "spool")
        self.spool = Spool(self.db, self.dir, self.policy)
        self.spool.register_source("hi", priority=1)
        self.spool.register_source("lo", priority=9)

    def tearDown(self) -> None:
        self.spool.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _feed(self, source: str, n_lines: int, start: int = 0) -> int:
        data = b"".join(line(start + i) for i in range(n_lines))
        return self.spool.add_chunk(source, data, n_lines)

    def test_chunk_offsets_are_monotonic_and_contiguous(self) -> None:
        c1 = self._feed("hi", 3)
        c2 = self._feed("hi", 2)
        r1, r2 = self.spool.get_chunk(c1), self.spool.get_chunk(c2)
        self.assertEqual(int(r1["start_off"]), 0)
        self.assertEqual(int(r1["end_off"]), int(r2["start_off"]))
        self.assertEqual(
            int(r2["end_off"]),
            self.spool.get_source("hi")["next_off"],
        )

    def test_ack_advances_and_reclaims(self) -> None:
        cid = self._feed("hi", 5)
        end = int(self.spool.get_chunk(cid)["end_off"])
        self.assertEqual(self.spool.pending_bytes("hi"), end)
        self.spool.apply_ack("hi", end)
        self.assertEqual(self.spool.pending_bytes("hi"), 0)
        self.assertEqual(
            int(self.spool.get_source("hi")["acked_offset"]), end
        )
        # 完整确认后载荷文件被删除
        self.assertFalse(
            os.path.exists(os.path.join(self.dir, "chunks", f"{cid}.payload"))
        )

    def test_quota_eviction_prefers_low_priority(self) -> None:
        self._feed("hi", 20)
        self._feed("lo", 20)
        total = self.spool.pending_bytes()
        gaps = self.spool.enforce_quota(total // 2)
        self.assertTrue(gaps)
        # 所有淘汰都应落在低优先级源 lo 上
        self.assertTrue(all(g.source == "lo" for g in gaps))
        hi = self.spool.stats()["sources"]["hi"]
        self.assertEqual(hi["pending_lines"], 20)  # 高优先级一行不丢

    def test_eviction_records_gap_and_never_touches_acked(self) -> None:
        cid = self._feed("lo", 10)
        row = self.spool.get_chunk(cid)
        s, e = int(row["start_off"]), int(row["end_off"])
        # 先确认前 3 行
        head = b"".join(line(i) for i in range(3))
        self.spool.apply_ack("lo", len(head))
        gaps = self.spool.enforce_quota(0)
        # 缺口起点不得早于已确认偏移
        for g in gaps:
            self.assertGreaterEqual(g.start_off, len(head))
            self.assertGreater(g.end_off, g.start_off)
        self.assertEqual(self.spool.pending_bytes("lo"), 0)
        # 缺口已落库
        db_gaps = self.spool.gaps()
        self.assertTrue(db_gaps)
        self.assertEqual(int(db_gaps[0]["start_off"]), len(head))

    def test_gap_ranges_do_not_overlap(self) -> None:
        for _ in range(6):
            self._feed("lo", 5)
        self.spool.enforce_quota(0)
        gaps = sorted(
            (g["start_off"], g["end_off"]) for g in self.spool.gaps()
        )
        for (a1, a2), (b1, b2) in zip(gaps, gaps[1:]):
            self.assertLessEqual(a2, b1)

    def test_orphan_payload_after_restart_is_removed(self) -> None:
        cid = self._feed("hi", 4)
        payload = os.path.join(self.dir, "chunks", f"{cid}.payload")
        self.assertTrue(os.path.exists(payload))
        self.spool.close()
        # 伪造一个 DB 不知道的载荷文件（崩溃在 rename 后、提交前）
        orphan = os.path.join(self.dir, "chunks", "99999.payload")
        with open(orphan, "wb") as fh:
            fh.write(b"junk\n")
        spool2 = Spool(self.db, self.dir, self.policy)
        self.assertFalse(os.path.exists(orphan))
        spool2.close()

    def test_lost_chunk_on_restart_becomes_gap(self) -> None:
        cid = self._feed("hi", 4)
        payload = os.path.join(self.dir, "chunks", f"{cid}.payload")
        self.spool.close()
        os.unlink(payload)  # 模拟载荷损坏/丢失而 DB 仍有 pending 记录
        spool2 = Spool(self.db, self.dir, self.policy)
        gaps = spool2.gaps()
        self.assertEqual(len(gaps), 1)
        self.assertEqual(gaps[0]["reason"], "lost_spool_chunk_on_restart")
        spool2.close()

    def test_completed_log_id_remains_identifiable_after_reap(self) -> None:
        """回归：滚动文件读到 EOF 后按陈旧路径被标 reap，再以新滚动名扫到时，
        仍能凭权威 log_id 查到该身份且 end_off 已绑定——agent 据此幂等跳过，
        绝不从头重读、把整文件内容作为新流字节重复入库。"""
        p1 = os.path.join(self.tmp, "svcA.log.1")
        fid = self.spool.register_file(
            "hi", p1, inode=100, start_off=-1, log_id="svcA-1-7",
            header_len=30,
        )
        # 模拟该文件已完整读取并收尾
        self.spool.mark_file_read(fid, 2924, 2954)
        self.spool.mark_file_finished(fid, 2924, 2954)
        # 文件被 rename 到更老的滚动名，但 DB 里的路径已陈旧 -> 被标 reap
        self.spool.mark_file_reaped(fid)

        # 存活视图（reaped=0）查不到，这正是旧逻辑误判为"新文件"的入口
        self.assertIsNone(self.spool.get_file_by_log_id("hi", "svcA-1-7"))
        # 全历史视图必须仍能确认该身份早已读到 EOF
        any_rec = self.spool.get_any_file_by_log_id("hi", "svcA-1-7")
        self.assertIsNotNone(any_rec)
        self.assertEqual(int(any_rec["id"]), fid)
        self.assertIsNotNone(any_rec["end_off"])

        # 重新以新路径登记同一 log_id：复用同一行，绝不产生第二个身份
        p3 = os.path.join(self.tmp, "svcA.log.3")
        fid2 = self.spool.register_file(
            "hi", p3, inode=100, start_off=-1, log_id="svcA-1-7",
            header_len=30,
        )
        self.assertEqual(fid2, fid)
        rows = self.spool.files("hi")
        self.assertEqual(
            [int(r["id"]) for r in rows if r["log_id"] == "svcA-1-7"], [fid]
        )


class FilePolicyTest(SpoolTestBase):
    policy = "file"

    def test_eviction_is_whole_chunk(self) -> None:
        c1 = self._feed("lo", 5)
        c2 = self._feed("lo", 5)
        row1 = self.spool.get_chunk(c1)
        gaps = self.spool.enforce_quota(0)
        # file 策略：整 chunk 淘汰，缺口恰好等于第一个 chunk 的完整区间
        self.assertTrue(
            any(
                g.start_off == int(row1["start_off"])
                and g.end_off == int(row1["end_off"])
                for g in gaps
            )
        )
        # 两个 chunk 最终都被淘汰，pending 清零
        self.assertEqual(self.spool.pending_bytes("lo"), 0)
        self.assertEqual(len(gaps), 2)
        _ = c2


class BytePolicyTest(SpoolTestBase):
    policy = "byte"

    def test_ack_trims_chunk_prefix(self) -> None:
        cid = self._feed("lo", 10)
        row = self.spool.get_chunk(cid)
        head = b"".join(line(i) for i in range(4))
        self.spool.apply_ack("lo", len(head))
        fresh = self.spool.get_chunk(cid)
        # 起点被推到 ACK 位置，物理载荷只剩后缀
        self.assertEqual(int(fresh["start_off"]), len(head))
        self.assertEqual(
            int(fresh["end_off"]) - int(fresh["start_off"]),
            int(row["end_off"]) - len(head),
        )
        payload = os.path.join(self.dir, "chunks", f"{cid}.payload")
        with open(payload, "rb") as fh:
            self.assertEqual(
                fh.read(), b"".join(line(i) for i in range(4, 10))
            )

    def test_partial_eviction_frees_only_needed_bytes(self) -> None:
        cid = self._feed("lo", 20)
        row = self.spool.get_chunk(cid)
        total = int(row["end_off"])
        # 只需要释放一半空间
        self.spool.enforce_quota(total // 2)
        remaining = self.spool.pending_bytes("lo")
        self.assertLessEqual(remaining, max(1, total // 2))
        self.assertGreater(remaining, 0)  # 不是整 chunk 清空
        gaps = self.spool.gaps()
        self.assertEqual(len(gaps), 1)
        # 缺口与剩余数据首尾相接，无重叠无空洞
        fresh = self.spool.get_chunk(cid)
        self.assertEqual(gaps[0]["end_off"], int(fresh["start_off"]))


if __name__ == "__main__":
    unittest.main(verbosity=2)
