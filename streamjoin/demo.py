"""演示入口: python -m streamjoin.demo

1. 流式跑演示场景, 逐事件打印输出与状态规模;
2. 快照/恢复演示: 在 R 侧空闲深处做快照, 换一个新算子从快照恢复,
   继续消费剩余日志, 验证输出与连续运行逐项一致(恢复边界随快照保留);
3. 用同一日志跑离线参照实现, 逐项对照并校验不变量。
"""
from __future__ import annotations

import pickle

from .compare import compare_results
from .events import Data
from .offline import run_offline
from .operator import IntervalJoinOperator, run_streaming
from .render import fmt_ts, render_event, render_output
from .scenario import WINDOW, build_scenario
from .rules import LEFT, RIGHT


def _state_line(op) -> str:
    return (f"      状态: 左缓冲 {len(op.buf[LEFT])} 条, 右缓冲 {len(op.buf[RIGHT])} 条, "
            f"清理时钟 {fmt_ts(op.trk.clock)}, "
            f"回收界 H_L={fmt_ts(op.trk.h[LEFT])} H_R={fmt_ts(op.trk.h[RIGHT])}")


def main() -> None:
    items, snap_idx = build_scenario()
    events = [e for kind, e in items if kind == "event"]

    print("=" * 76)
    print(f"区间连接演示  窗口: r.ts ∈ [l.ts + ({WINDOW.lower}), l.ts + {WINDOW.upper}]")
    print("规则: 清理时钟 = min(活跃侧水位); 空闲侧退出取 min; "
          "回收界 H_L = 时钟 - upper, H_R = 时钟 + lower")
    print("=" * 76)

    # ---------- 1. 流式运行(带轨迹) ----------
    phase_titles = {}
    idx = -1
    for kind, v in items:
        if kind == "phase":
            phase_titles[idx + 1] = v
        else:
            idx += 1

    def trace(i, ev, outs, op):
        if i in phase_titles:
            print(f"\n--- {phase_titles[i]} ---")
        note = ""
        if isinstance(ev, Data) and ev.payload:
            note = f"  ({ev.payload})"
        print(f"[{i:2d}] {render_event(ev)}{note}")
        for o in outs:
            print(f"      {render_output(o, WINDOW)}")
        print(_state_line(op))

    stream = run_streaming(events, WINDOW, on_event=trace)

    print("\n--- 运行结束 ---")
    print(f"左侧缓冲峰值 {stream.max_buffered[LEFT]} 条, "
          f"右侧缓冲峰值 {stream.max_buffered[RIGHT]} 条 "
          f"(左侧共 10 条数据 —— 空闲期间内存有界)")
    print(f"结束时保留状态: {stream.final_state}")

    # ---------- 2. 快照 / 恢复演示 ----------
    print("\n" + "=" * 76)
    print(f"快照/恢复演示: 在事件 {snap_idx} 之前(R 侧空闲深处)做快照, "
          f"换新算子恢复后继续")
    print("=" * 76)
    op2 = IntervalJoinOperator(WINDOW)
    prefix_outs = []
    for ev in events[:snap_idx]:
        prefix_outs.extend(op2.process(ev))
    # 快照经序列化往返(模拟落盘), 恢复到全新算子
    snap = pickle.loads(pickle.dumps(op2.snapshot()))
    print(f"快照内容: 时钟={fmt_ts(snap['tracker']['clock'])}, "
          f"H_L={fmt_ts(snap['tracker']['h'][LEFT])}, "
          f"H_R={fmt_ts(snap['tracker']['h'][RIGHT])}, "
          f"epoch={snap['epoch']}, 缓冲="
          f"{ {s: len(b) for s, b in snap['buf'].items()} }")
    op3 = IntervalJoinOperator.restore(snap)
    suffix_outs = []
    for ev in events[snap_idx:]:
        outs = op3.process(ev)
        suffix_outs.extend(outs)
        for o in outs:
            if isinstance(ev, Data) and ev.payload:
                print(f"      {render_output(o, WINDOW)}   <- 恢复后")
    recovered = prefix_outs + suffix_outs
    same = recovered == stream.outputs
    print(f"\n恢复后全部输出与连续运行逐项一致: "
          f"{'✓ 是' if same else '✗ 否'} ({len(recovered)} 项)")
    assert same, "快照恢复后输出与连续运行不一致!"

    # ---------- 3. 离线逐项对照 ----------
    print("\n" + "=" * 76)
    print("离线参照实现(同一套迟到规则)逐项对照")
    print("=" * 76)
    offline = run_offline(events, WINDOW)
    report = compare_results(events, WINDOW, stream, offline)
    for line in report.lines:
        print(line)
    print(f"\n总体: {'✓ 全部一致' if report.ok else '✗ 存在不一致'}")
    if not report.ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
