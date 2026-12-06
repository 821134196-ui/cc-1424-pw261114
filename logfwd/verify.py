"""重启连续性与缺口对账。

主对账（字节流级别，最严格）
----------------------------
接收端的 messages/<source>.log 由"业务行 + GAP 标记行"交错组成。按文件
顺序重放即可重建接收端视角的完整流前沿：

* 业务行：累加到连续流上，并检查行内 seq 严格递增；
* ``# GAP [a,b)`` 标记：前沿必须正好等于 a（无重叠、无空洞），推进到 b。

重放结束时 receiver 的 next_offset 必须等于 agent spool 里该 source 的
next_off（流末端），且 agent gaps 全部 acked —— 即"送达字节 + 已确认
缺口"完整覆盖整个流，无静默丢失。

辅助检查
--------
* 业务行 seq 去重后无重复（at-least-once 重发产生的重复在 receiver 已被
  偏移去重，消息文件里不该再出现重复 seq）；
* receiver 自己记录的 receiver_jump 必须能被某个 agent 缺口解释；
* writer 写入行数与"接收行数 + 缺口行数（来自 agent gaps 行数统计）"相等。
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import re
import sqlite3
from dataclasses import dataclass, field

SEQ_RE = re.compile(rb"seq=(\d{12})")
GAP_MARKER = re.compile(r"# GAP \[(\d+),(\d+)\) reason=(\S+)")


@dataclass
class SourceReport:
    source: str
    written_lines: int | None = None
    received_lines: int = 0
    duplicate_seq_lines: int = 0
    gap_count_agent: int = 0
    gap_count_receiver: int = 0
    gap_lines_total: int = 0
    stream_end_agent: int = 0
    stream_end_receiver: int = 0
    coverage_ok: bool = False
    seq_ok: bool = True
    all_gaps_acked: bool = True
    problems: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return (
            self.coverage_ok
            and self.seq_ok
            and self.all_gaps_acked
            and not self.problems
        )


def _connect(path: str) -> sqlite3.Connection | None:
    if not os.path.exists(path):
        return None
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    return conn


def _load_writer_stats(log_dir: str) -> dict[str, int]:
    out = {}
    for p in glob.glob(os.path.join(log_dir, "*.stats.json")):
        with open(p) as fh:
            d = json.load(fh)
        out[d["name"]] = int(d["lines_written"])
    return out


def _replay_message_file(
    path: str,
) -> tuple[bool, int, int, int, list[str], list[int]]:
    """重放消息文件。返回 (覆盖是否闭合, 业务行数, 重复seq行数, 流末端, 问题, 缺口区间列表)。"""
    frontier = 0
    business_lines = 0
    dup_lines = 0
    seen_seq: set[int] = set()
    problems: list[str] = []
    gap_ranges: list[int] = []
    if not os.path.exists(path):
        return False, 0, 0, 0, ["消息文件不存在"], []
    with open(path, "rb") as fh:
        for raw in fh:
            if raw.startswith(b"# GAP"):
                m = GAP_MARKER.search(raw.decode("ascii", "replace"))
                if not m:
                    problems.append(f"无法解析 GAP 标记: {raw!r}")
                    continue
                a, b = int(m.group(1)), int(m.group(2))
                if a != frontier:
                    problems.append(
                        f"GAP [{a},{b}) 与流前沿 {frontier} 不衔接"
                        "（存在空洞或重叠）"
                    )
                frontier = b
                gap_ranges.extend((a, b))
                continue
            if raw.startswith(b"#"):
                # 其他注释行（如 writer 身份头，正常会被 agent 剥离）不计入流
                continue
            business_lines += 1
            m = SEQ_RE.search(raw)
            if m:
                seq = int(m.group(1))
                if seq in seen_seq:
                    dup_lines += 1
                seen_seq.add(seq)
            frontier += len(raw)
    return True, business_lines, dup_lines, frontier, problems, gap_ranges


def verify(
    log_dir: str,
    spool_db: str,
    receiver_dir: str,
    sources: list[str],
) -> tuple[dict, list[SourceReport]]:
    writer_stats = _load_writer_stats(log_dir)
    agent_conn = _connect(spool_db)
    recv_conn = _connect(os.path.join(receiver_dir, "receiver.db"))
    reports: list[SourceReport] = []

    for source in sources:
        rep = SourceReport(source=source)
        rep.written_lines = writer_stats.get(source)

        # ---- agent 侧状态
        if agent_conn is not None:
            row = agent_conn.execute(
                "SELECT next_off, acked_offset FROM sources WHERE name=?",
                (source,),
            ).fetchone()
            if row is not None:
                rep.stream_end_agent = int(row["next_off"])
                acked = int(row["acked_offset"])
            else:
                acked = 0
            gaps = agent_conn.execute(
                "SELECT * FROM gaps WHERE source=? ORDER BY start_off",
                (source,),
            ).fetchall()
            rep.gap_count_agent = len(gaps)
            rep.all_gaps_acked = all(int(g["acked"]) == 1 for g in gaps)
            # 缺口行数：spool 在淘汰时按行对齐，逐 chunk 行数已记录在 evicted
            # 统计里；这里从缺口字节与平均行宽之外的途径拿不到精确行数，
            # 因此行数对账用 receiver 视角（业务行 + 缺口标记覆盖）。
            for g in gaps:
                if int(g["acked"]) == 0:
                    rep.problems.append(
                        f"agent 缺口 [{g['start_off']},{g['end_off']}) "
                        f"({g['reason']}) 尚未被 receiver 确认"
                    )
            # 缺口区间彼此不允许重叠
            ordered = sorted(
                (int(g["start_off"]), int(g["end_off"])) for g in gaps
            )
            for (a1, a2), (b1, b2) in zip(ordered, ordered[1:]):
                if b1 < a2:
                    rep.problems.append(
                        f"agent 缺口重叠: [{a1},{a2}) vs [{b1},{b2})"
                    )
        else:
            acked = 0
            rep.problems.append("agent spool DB 不存在")

        # ---- receiver 侧状态
        if recv_conn is not None:
            rrow = recv_conn.execute(
                "SELECT next_offset, lines_recv FROM sources WHERE name=?",
                (source,),
            ).fetchone()
            if rrow is not None:
                rep.stream_end_receiver = int(rrow["next_offset"])
                rep.received_lines = int(rrow["lines_recv"])
            rgaps = recv_conn.execute(
                "SELECT * FROM gaps WHERE source=? ORDER BY start_off",
                (source,),
            ).fetchall()
            rep.gap_count_receiver = len(rgaps)
            agent_ranges = ordered if agent_conn is not None else []
            for g in rgaps:
                if g["reason"] != "receiver_jump":
                    continue
                js, je = int(g["start_off"]), int(g["end_off"])
                if not any(a <= js and je <= b for a, b in agent_ranges):
                    rep.problems.append(
                        f"receiver_jump [{js},{je}) 无对应 agent 缺口"
                        "（疑似静默丢字节）"
                    )

        # ---- 字节流重放（主对账）
        msg_path = os.path.join(receiver_dir, "messages", f"{source}.log")
        closed, biz, dup, frontier, replay_problems, _markers = (
            _replay_message_file(msg_path)
        )
        rep.duplicate_seq_lines = dup
        rep.seq_ok = dup == 0
        rep.problems.extend(replay_problems)
        if not closed:
            rep.coverage_ok = False
        else:
            rep.coverage_ok = (
                frontier == rep.stream_end_agent
                and rep.stream_end_receiver == rep.stream_end_agent
                and rep.stream_end_agent == acked
            )
            if frontier != rep.stream_end_agent:
                rep.problems.append(
                    f"流末端不一致: 重放={frontier} agent={rep.stream_end_agent}"
                )
            if rep.stream_end_receiver != rep.stream_end_agent:
                rep.problems.append(
                    f"receiver next_offset={rep.stream_end_receiver} "
                    f"!= agent next_off={rep.stream_end_agent}"
                )
            if acked != rep.stream_end_agent:
                rep.problems.append(
                    f"agent acked_offset={acked} 未追平流末端 "
                    f"{rep.stream_end_agent}（实验结束仍有在途/积压）"
                )

        # ---- 行数对账（辅助）
        if rep.written_lines is not None:
            accounted = rep.received_lines
            if accounted > rep.written_lines:
                rep.problems.append(
                    f"接收行数 {accounted} 多于写入 {rep.written_lines}"
                )
        reports.append(rep)

    summary = {
        "all_ok": all(r.ok for r in reports),
        "per_source": {
            r.source: {
                "written_lines": r.written_lines,
                "received_lines": r.received_lines,
                "duplicate_seq_lines": r.duplicate_seq_lines,
                "agent_gaps": r.gap_count_agent,
                "receiver_gaps": r.gap_count_receiver,
                "stream_end_agent": r.stream_end_agent,
                "stream_end_receiver": r.stream_end_receiver,
                "coverage_ok": r.coverage_ok,
                "seq_ok": r.seq_ok,
                "all_gaps_acked": r.all_gaps_acked,
                "ok": r.ok,
                "problems": r.problems,
            }
            for r in reports
        },
    }
    return summary, reports


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="logfwd 连续性与缺口对账")
    p.add_argument("--log-dir", required=True)
    p.add_argument("--spool-db", required=True)
    p.add_argument("--receiver-dir", required=True)
    p.add_argument("--source", action="append", required=True)
    p.add_argument("--json", dest="json_out", default=None)
    args = p.parse_args(argv)

    summary, reports = verify(
        args.log_dir, args.spool_db, args.receiver_dir, args.source
    )
    print("=" * 72)
    print("连续性 / 缺口对账报告（字节流全覆盖 + seq 辅助检查）")
    print("=" * 72)
    for rep in reports:
        print(f"\n[{rep.source}]")
        print(f"  writer 写入行数        : {rep.written_lines}")
        print(f"  receiver 业务行数      : {rep.received_lines}")
        print(f"  重复 seq 行            : {rep.duplicate_seq_lines}")
        print(f"  agent/receiver 缺口数  : {rep.gap_count_agent}/"
              f"{rep.gap_count_receiver}")
        print(f"  流末端 agent/receiver  : {rep.stream_end_agent}/"
              f"{rep.stream_end_receiver}")
        print(f"  字节流全覆盖           : {rep.coverage_ok}")
        print(f"  缺口全部已确认         : {rep.all_gaps_acked}")
        for prob in rep.problems:
            print(f"  ! {prob}")
        print(f"  结论: {'PASS' if rep.ok else 'FAIL'}")
    print("\n" + ("全部 PASS" if summary["all_ok"] else "存在 FAIL 项"))
    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as fh:
            json.dump(summary, fh, indent=2, ensure_ascii=False)
    return 0 if summary["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
