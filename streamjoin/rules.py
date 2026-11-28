"""连接条件与迟到规则 —— 流式算子与离线参照实现的共同事实来源。

语义定义(两边共用,不得各自改写):

* 区间连接: 右记录 r 匹配左记录 l 当且仅当
      l.key == r.key 且  l.ts + lower <= r.ts <= l.ts + upper

* 每侧有独立水位 W_L / W_R(单调不减),语义为"本侧(活跃期间)不会再发
  ts <= W 的数据"。

* 清理时钟 clock = min(各 *活跃* 侧水位);空闲侧退出取 min。
  一侧空闲时,另一侧的状态因此可以被回收 —— 内存有界。

* 回收边界(恢复边界):
      H_L = max(clock - upper)   左侧状态只保留 l.ts >= H_L
      H_R = max(clock + lower)   右侧状态只保留 r.ts >= H_R
  均单调不减。状态被回收后,任何能与它匹配的记录到达时必然被
  下面的接受规则拒收,因此不存在静默丢失。

* 接受规则(迟到判定),数据到达时依次检查:
      1. 本侧处于空闲            -> 拒收(协议违规)
      2. ts <= 本侧水位          -> 拒收(低于本侧水位)
      3. 左记录: l.ts + lower <  H_R  -> 拒收(对侧状态已回收)
         右记录: r.ts - upper <  H_L  -> 拒收(对侧状态已回收)
"""
from __future__ import annotations

from dataclasses import dataclass

LEFT = "L"
RIGHT = "R"
SIDES = (LEFT, RIGHT)

NEG_INF = -(10**18)

# 拒收原因
BELOW_OWN_WATERMARK = "below-own-watermark"   # 低于本侧水位
STATE_RECLAIMED = "state-reclaimed"           # 对侧状态已回收,无法补交
WHILE_IDLE = "while-idle"                     # 本侧空闲期间到达(协议违规)


@dataclass(frozen=True)
class Window:
    """区间连接窗口: r.ts ∈ [l.ts + lower, l.ts + upper](闭区间, lower 可为负)。"""
    lower: int
    upper: int

    def __post_init__(self):
        if self.lower > self.upper:
            raise ValueError(f"非法窗口: lower={self.lower} > upper={self.upper}")


def matches(l_ts: int, r_ts: int, w: Window) -> bool:
    """连接条件本身 —— 每条输出的 Match 都可以用本函数独立核对。"""
    return l_ts + w.lower <= r_ts <= l_ts + w.upper


# ---- 回收边界(由清理时钟推出) ----

def left_horizon(clock: int, w: Window) -> int:
    """左侧状态的回收边界: l.ts < 该值的左记录可以被回收。"""
    return clock - w.upper


def right_horizon(clock: int, w: Window) -> int:
    """右侧状态的回收边界: r.ts < 该值的右记录可以被回收。"""
    return clock + w.lower


# ---- 接受规则(迟到判定) ----

def left_acceptable(l_ts: int, h_right: int, w: Window) -> bool:
    """左记录可接受 <=> 它可能匹配到的最老右记录仍在保留范围内。"""
    return l_ts + w.lower >= h_right


def right_acceptable(r_ts: int, h_left: int, w: Window) -> bool:
    """右记录可接受 <=> 它可能匹配到的最老左记录仍在保留范围内。"""
    return r_ts - w.upper >= h_left


def other(side: str) -> str:
    return RIGHT if side == LEFT else LEFT


class ClockTracker:
    """清理时钟与回收边界的推进机(流式算子与离线实现共用)。

    只负责: 水位登记、空闲/恢复切换、时钟前进、回收边界取 max。
    不管缓冲区,也不管逐条数据的分类。
    """

    def __init__(self, window: Window):
        self.w = window
        self.W = {LEFT: NEG_INF, RIGHT: NEG_INF}
        self.idle = {LEFT: False, RIGHT: False}
        self.clock = NEG_INF
        self.h = {LEFT: NEG_INF, RIGHT: NEG_INF}  # h[L]=H_L, h[R]=H_R

    def effective_clock(self) -> int:
        """min(活跃侧水位);双侧都空闲时时钟冻结。"""
        vals = [self.W[s] for s in SIDES if not self.idle[s]]
        return min(vals) if vals else self.clock

    def advance(self) -> bool:
        """尝试推进时钟。时钟严格前进时返回 True(此时应做一次状态清扫)。"""
        c = self.effective_clock()
        if c <= self.clock:
            return False
        self.clock = c
        self.h[LEFT] = max(self.h[LEFT], left_horizon(c, self.w))
        self.h[RIGHT] = max(self.h[RIGHT], right_horizon(c, self.w))
        return True

    # ---- 快照(恢复边界必须随快照持久化) ----

    def state(self) -> dict:
        return {
            "W": dict(self.W),
            "idle": dict(self.idle),
            "clock": self.clock,
            "h": dict(self.h),
        }

    def load_state(self, s: dict) -> None:
        self.W = dict(s["W"])
        self.idle = dict(s["idle"])
        self.clock = s["clock"]
        self.h = dict(s["h"])
