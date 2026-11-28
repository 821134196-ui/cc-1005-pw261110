"""离线参照实现: 与流式算子采用同一套迟到规则(rules.py / ClockTracker),
但用完全不同的计算结构 ——

* 不维护增量缓冲区,不做即时探测;
* 第一遍顺序扫描日志,得到每条数据的 接受/拒收 判定与 时钟/回收界时间线;
* 匹配用"已接受集合上的嵌套循环"重算;
* 回收事件由时间线反推: 每条已接受记录在"第一次清扫越过其 ts"处被回收;
* 最终保留状态 = 已接受 - 已回收。

假定日志协议合法(校验是流式算子的职责)。
"""
from __future__ import annotations

from dataclasses import dataclass, field

from . import rules
from .events import (
    Accept, Active, Data, Eviction, Idle, Match, Notice, Reject, Watermark,
)
from .rules import LEFT, RIGHT, ClockTracker, Window


@dataclass
class OfflineResult:
    accepts: list = field(default_factory=list)
    matches: list = field(default_factory=list)
    rejects: list = field(default_factory=list)
    evictions: list = field(default_factory=list)
    notices: list = field(default_factory=list)
    retained: list = field(default_factory=list)   # 结束时仍保留的 (side, rid, ts)


def _resume_boundary(trk: ClockTracker, w: Window, side: str) -> int:
    own = trk.W[side] + 1
    if side == LEFT:
        return max(own, trk.h[RIGHT] - w.lower)
    return max(own, trk.h[LEFT] + w.upper)


def run_offline(events, window: Window) -> OfflineResult:
    res = OfflineResult()
    trk = ClockTracker(window)
    accepted = []            # (idx, Data) 按日志顺序
    timeline = []            # 每个事件之后: (clock, h_L, h_R, 本事件是否触发了清扫)

    # ---- 第一遍: 分类 + 时间线 ----
    for idx, ev in enumerate(events):
        swept = False
        if isinstance(ev, Watermark):
            trk.W[ev.side] = ev.ts
            swept = trk.advance()
        elif isinstance(ev, Idle):
            trk.idle[ev.side] = True
            res.notices.append(Notice("idle", ev.side, ev.epoch, trk.clock,
                                      trk.h[LEFT], trk.h[RIGHT], None, idx))
            swept = trk.advance()
        elif isinstance(ev, Active):
            trk.idle[ev.side] = False
            res.notices.append(Notice("active", ev.side, ev.epoch, trk.clock,
                                      trk.h[LEFT], trk.h[RIGHT],
                                      _resume_boundary(trk, window, ev.side), idx))
            swept = trk.advance()
        elif isinstance(ev, Data):
            side = ev.side
            if trk.idle[side]:
                res.rejects.append(Reject(ev.rid, side, ev.ts, rules.WHILE_IDLE,
                                          trk.W[side], idx))
            elif ev.ts <= trk.W[side]:
                res.rejects.append(Reject(ev.rid, side, ev.ts,
                                          rules.BELOW_OWN_WATERMARK,
                                          trk.W[side], idx))
            else:
                ok = (rules.left_acceptable(ev.ts, trk.h[RIGHT], window)
                      if side == LEFT else
                      rules.right_acceptable(ev.ts, trk.h[LEFT], window))
                if not ok:
                    res.rejects.append(Reject(ev.rid, side, ev.ts,
                                              rules.STATE_RECLAIMED,
                                              trk.h[rules.other(side)], idx))
                else:
                    res.accepts.append(Accept(ev.rid, side, ev.ts, idx))
                    accepted.append((idx, ev))
        else:
            raise TypeError(f"未知事件: {ev!r}")
        timeline.append((trk.clock, trk.h[LEFT], trk.h[RIGHT], swept))

    # ---- 匹配: 已接受集合上的嵌套循环(与缓冲区/回收无关) ----
    lefts = [(i, r) for i, r in accepted if r.side == LEFT]
    rights = [(i, r) for i, r in accepted if r.side == RIGHT]
    for li, l in lefts:
        for ri, r in rights:
            if l.key == r.key and rules.matches(l.ts, r.ts, window):
                res.matches.append(Match(l.rid, r.rid, l.key, l.ts, r.ts,
                                         max(li, ri)))

    # ---- 回收: 由时间线反推每条已接受记录的回收点 ----
    evicted_rids = set()
    for idx, rec in accepted:
        for j in range(idx + 1, len(timeline)):
            clock_j, h_l, h_r, swept_j = timeline[j]
            horizon = h_l if rec.side == LEFT else h_r
            if swept_j and horizon > rec.ts:
                res.evictions.append(Eviction(rec.rid, rec.side, rec.ts,
                                              horizon, clock_j, j))
                evicted_rids.add(rec.rid)
                break

    # ---- 结束时的保留状态 ----
    res.retained = sorted((rec.side, rec.rid, rec.ts)
                          for _, rec in accepted if rec.rid not in evicted_rids)
    return res
