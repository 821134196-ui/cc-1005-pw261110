"""流式区间连接算子: 增量状态、水位推进、空闲/恢复、状态回收、快照。

算子是事件日志的纯函数(同一日志重放必得同一输出),这是"可重放"的基础。
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Optional

from . import rules
from .events import (
    Accept, Active, Data, Eviction, Idle, Match, Notice, Reject, Watermark,
)
from .rules import LEFT, RIGHT, SIDES, ClockTracker, Window


class ProtocolError(ValueError):
    """输入日志违反协议(水位回退、重复空闲、epoch 不配对等)。"""


class IntervalJoinOperator:
    def __init__(self, window: Window):
        self.w = window
        self.trk = ClockTracker(window)
        self.epoch = {LEFT: 0, RIGHT: 0}      # 每侧当前 epoch(Idle 时 +1)
        self.buf = {LEFT: [], RIGHT: []}      # 保留中的记录(演示用列表即可)
        self.idx = -1                         # 已处理事件的下标

    # ---------------- 主入口 ----------------

    def process(self, ev) -> list:
        self.idx += 1
        if isinstance(ev, Data):
            return self._on_data(ev)
        if isinstance(ev, Watermark):
            return self._on_watermark(ev)
        if isinstance(ev, Idle):
            return self._on_idle(ev)
        if isinstance(ev, Active):
            return self._on_active(ev)
        raise TypeError(f"未知事件: {ev!r}")

    # ---------------- 水位 / 空闲 / 恢复 ----------------

    def _on_watermark(self, ev: Watermark) -> list:
        cur = self.trk.W[ev.side]
        if ev.ts < cur:
            raise ProtocolError(f"{ev.side} 侧水位回退: {ev.ts} < {cur}")
        self.trk.W[ev.side] = ev.ts
        return self._advance_clock()

    def _on_idle(self, ev: Idle) -> list:
        if self.trk.idle[ev.side]:
            raise ProtocolError(f"{ev.side} 侧重复声明空闲")
        self.epoch[ev.side] += 1
        if ev.epoch != self.epoch[ev.side]:
            raise ProtocolError(
                f"{ev.side} 侧空闲 epoch 不配: 期望 {self.epoch[ev.side]}, 收到 {ev.epoch}")
        self.trk.idle[ev.side] = True
        notice = Notice("idle", ev.side, ev.epoch, self.trk.clock,
                        self.trk.h[LEFT], self.trk.h[RIGHT], None, self.idx)
        # 空闲侧退出取 min,时钟可能立刻前进 -> 触发回收
        return [notice] + self._advance_clock()

    def _on_active(self, ev: Active) -> list:
        if not self.trk.idle[ev.side]:
            raise ProtocolError(f"{ev.side} 侧并未空闲, 却收到 Active")
        if ev.epoch != self.epoch[ev.side]:
            raise ProtocolError(
                f"{ev.side} 侧恢复 epoch 不配: 期望 {self.epoch[ev.side]}, 收到 {ev.epoch}")
        self.trk.idle[ev.side] = False
        notice = Notice("active", ev.side, ev.epoch, self.trk.clock,
                        self.trk.h[LEFT], self.trk.h[RIGHT],
                        self._resume_boundary(ev.side), self.idx)
        return [notice] + self._advance_clock()

    def _resume_boundary(self, side: str) -> int:
        """恢复边界: 恢复后新数据被完整接受的最小 ts。

        左: l.ts >= max(W_L + 1, H_R - lower);  右: r.ts >= max(W_R + 1, H_L + upper)
        """
        own = self.trk.W[side] + 1
        if side == LEFT:
            return max(own, self.trk.h[RIGHT] - self.w.lower)
        return max(own, self.trk.h[LEFT] + self.w.upper)

    def _advance_clock(self) -> list:
        if not self.trk.advance():
            return []
        outs = []
        for side in SIDES:
            outs.extend(self._sweep(side))
        return outs

    def _sweep(self, side: str) -> list:
        """回收该侧所有越过保留界的状态,逐条给出释放内存的原因。"""
        horizon = self.trk.h[side]
        kept, outs = [], []
        for rec in self.buf[side]:
            if rec.ts < horizon:
                outs.append(Eviction(rec.rid, side, rec.ts, horizon,
                                     self.trk.clock, self.idx))
            else:
                kept.append(rec)
        self.buf[side] = kept
        return outs

    # ---------------- 数据 ----------------

    def _on_data(self, ev: Data) -> list:
        side = ev.side
        trk = self.trk
        # 1) 本侧空闲期间到达: 协议违规,拒收
        if trk.idle[side]:
            return [Reject(ev.rid, side, ev.ts, rules.WHILE_IDLE,
                           trk.W[side], self.idx)]
        # 2) 低于本侧水位: 违反水位承诺,拒收
        if ev.ts <= trk.W[side]:
            return [Reject(ev.rid, side, ev.ts, rules.BELOW_OWN_WATERMARK,
                           trk.W[side], self.idx)]
        # 3) 对侧状态已回收: 无法补交,拒收
        opp = rules.other(side)
        ok = (rules.left_acceptable(ev.ts, trk.h[RIGHT], self.w) if side == LEFT
              else rules.right_acceptable(ev.ts, trk.h[LEFT], self.w))
        if not ok:
            return [Reject(ev.rid, side, ev.ts, rules.STATE_RECLAIMED,
                           trk.h[opp], self.idx)]
        # 接受: 先与对侧保留中的记录连接,再入本侧缓冲
        outs = [Accept(ev.rid, side, ev.ts, self.idx)]
        for o in self.buf[opp]:
            if o.key != ev.key:
                continue
            l, r = (ev, o) if side == LEFT else (o, ev)
            if rules.matches(l.ts, r.ts, self.w):
                outs.append(Match(l.rid, r.rid, l.key, l.ts, r.ts, self.idx))
        self.buf[side].append(ev)
        return outs

    # ---------------- 快照 / 恢复 ----------------

    def snapshot(self) -> dict:
        """纯数据快照(可序列化)。回收边界 H_L/H_R 与 epoch 都在其中:
        恢复后补发的旧数据仍按同一边界拒收。"""
        return {
            "window": (self.w.lower, self.w.upper),
            "tracker": self.trk.state(),
            "epoch": dict(self.epoch),
            "buf": {s: list(self.buf[s]) for s in SIDES},
            "idx": self.idx,
        }

    @classmethod
    def restore(cls, snap: dict) -> "IntervalJoinOperator":
        op = cls(Window(*snap["window"]))
        op.trk.load_state(snap["tracker"])
        op.epoch = dict(snap["epoch"])
        op.buf = {s: list(snap["buf"][s]) for s in SIDES}
        op.idx = snap["idx"]
        return op

    def state_dump(self) -> list:
        """当前保留状态(排序后的 (side, rid, ts) 列表),用于与离线实现对照。"""
        return sorted((s, rec.rid, rec.ts) for s in SIDES for rec in self.buf[s])


# ---------------- 便捷运行器 ----------------


@dataclass
class RunResult:
    outputs: list            # 全部输出(按产生顺序)
    final_state: list        # 结束时的保留状态 state_dump()
    max_buffered: dict       # 运行期间各侧缓冲区的峰值条数(内存有界的证据)


def run_streaming(events, window: Window,
                  on_event: Optional[Callable] = None) -> RunResult:
    op = IntervalJoinOperator(window)
    outputs, max_buf = [], {LEFT: 0, RIGHT: 0}
    for ev in events:
        outs = op.process(ev)
        outputs.extend(outs)
        for s in SIDES:
            max_buf[s] = max(max_buf[s], len(op.buf[s]))
        if on_event is not None:
            on_event(op.idx, ev, outs, op)
    return RunResult(outputs, op.state_dump(), max_buf)
