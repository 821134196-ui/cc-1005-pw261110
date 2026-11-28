"""输入事件与算子输出类型。

输入事件(全部进入日志,可重放):
    Data      一条数据记录
    Watermark 某侧水位推进
    Idle      某侧声明空闲(带 epoch,可配对的恢复信号)
    Active    某侧恢复(与最近一次 Idle 的 epoch 配对)

输出(五类,逐项可核对):
    Accept    记录被接受并进入状态
    Match     一对可核对的匹配(可用 rules.matches 独立验证)
    Reject    无法再接受的迟到输入(带原因与相关边界)
    Eviction  状态被回收(释放内存的原因:时钟与保留界)
    Notice    空闲/恢复通知(恢复时给出恢复边界)
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

# ---------------- 输入事件 ----------------


@dataclass(frozen=True)
class Data:
    rid: str          # 记录唯一 id(日志内)
    side: str         # "L" / "R"
    key: str          # 连接键
    ts: int           # 事件时间
    payload: str = ""


@dataclass(frozen=True)
class Watermark:
    side: str
    ts: int           # 单调不减;语义: 本侧(活跃期间)不再发 ts <= 该值的数据


@dataclass(frozen=True)
class Idle:
    """空闲声明: 本侧暂停输出,其水位退出清理时钟(对侧状态可被回收)。

    不承诺"以后不再补发" —— 恢复后允许补发 ts > 本侧水位 的旧数据,
    但是否仍能被接受由恢复边界决定。
    """
    side: str
    epoch: int        # 每侧从 1 递增,与恢复信号配对,保证重放时一一对应


@dataclass(frozen=True)
class Active:
    """恢复信号: 与最近一次 Idle 的 epoch 配对。"""
    side: str
    epoch: int


# ---------------- 算子输出 ----------------


@dataclass(frozen=True)
class Accept:
    rid: str
    side: str
    ts: int
    at_idx: int       # 触发它的输入事件在日志中的下标


@dataclass(frozen=True)
class Match:
    l_rid: str
    r_rid: str
    key: str
    l_ts: int
    r_ts: int
    at_idx: int


@dataclass(frozen=True)
class Reject:
    rid: str
    side: str
    ts: int
    reason: str       # rules.BELOW_OWN_WATERMARK / STATE_RECLAIMED / WHILE_IDLE
    boundary: int     # 相关边界: 本侧水位,或对侧状态的回收界
    at_idx: int


@dataclass(frozen=True)
class Eviction:
    """状态回收事件 —— 释放内存的原因: ts 越过了保留界 horizon(由时钟 clock 推出)。"""
    rid: str
    side: str
    ts: int
    horizon: int      # 该侧状态的保留界 H
    clock: int        # 触发回收时的清理时钟
    at_idx: int


@dataclass(frozen=True)
class Notice:
    """空闲/恢复通知。恢复时 resume_min_ts 即恢复边界:
    恢复后新数据 ts >= resume_min_ts 才能被完整接受,低于它的补发将被拒收。"""
    kind: str         # "idle" / "active"
    side: str
    epoch: int
    clock: int
    h_left: int
    h_right: int
    resume_min_ts: Optional[int]
    at_idx: int
