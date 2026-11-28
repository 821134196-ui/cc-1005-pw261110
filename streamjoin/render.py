"""把事件与输出渲染成可读的中文行(仅演示用;对照逻辑不依赖这些字符串)。"""
from __future__ import annotations

from . import rules
from .events import (
    Accept, Active, Data, Eviction, Idle, Match, Notice, Reject, Watermark,
)
from .rules import NEG_INF, Window


def fmt_ts(t: int) -> str:
    return "-∞" if t <= NEG_INF else str(t)


def render_event(ev) -> str:
    if isinstance(ev, Data):
        return f"数据 {ev.rid}: {ev.side} 键{ev.key} @{ev.ts}"
    if isinstance(ev, Watermark):
        return f"水位 {ev.side} := {ev.ts}"
    if isinstance(ev, Idle):
        return f"空闲声明 {ev.side} (epoch={ev.epoch})"
    if isinstance(ev, Active):
        return f"恢复 {ev.side} (epoch={ev.epoch})"
    return repr(ev)


def render_output(o, w: Window) -> str:
    if isinstance(o, Accept):
        return f"✓ 接受 {o.rid} ({o.side}@{o.ts}), 进入{o.side}侧状态"
    if isinstance(o, Match):
        return (f"⇄ 匹配 {o.l_rid}(L@{o.l_ts}) × {o.r_rid}(R@{o.r_ts}) 键={o.key} "
                f"[可核对: {o.l_ts}+({w.lower}) <= {o.r_ts} <= {o.l_ts}+{w.upper}]")
    if isinstance(o, Reject):
        if o.reason == rules.BELOW_OWN_WATERMARK:
            why = f"低于本侧水位 {o.boundary}"
        elif o.reason == rules.STATE_RECLAIMED:
            why = f"对侧状态已回收至 {o.boundary}, 无法补交"
        else:
            why = "本侧处于空闲(协议违规)"
        return f"✗ 拒收 {o.rid} ({o.side}@{o.ts}): {why}"
    if isinstance(o, Eviction):
        return (f"♻ 回收 {o.rid} ({o.side}@{o.ts}): 过期 —— "
                f"ts 越过保留界 {o.horizon}(清理时钟={o.clock})")
    if isinstance(o, Notice):
        if o.kind == "idle":
            return (f"⚑ {o.side} 侧进入空闲 (epoch={o.epoch}): "
                    f"其水位退出清理时钟, 对侧状态可被回收; 不承诺不再补发")
        return (f"⚑ {o.side} 侧恢复 (epoch={o.epoch}): "
                f"恢复边界 —— 新数据 ts >= {o.resume_min_ts} 才能被完整接受, "
                f"低于它的补发将被拒收")
    return repr(o)
