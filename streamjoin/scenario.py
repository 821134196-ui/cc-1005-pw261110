"""演示场景: 慢侧空闲 -> 对侧继续推进并回收 -> 慢侧恢复 -> 补发撞上回收。

窗口: lower=-5, upper=10, 即 r.ts ∈ [l.ts - 5, l.ts + 10]。

事件序列(下标即日志顺序)手工设计,黄金断言见 tests:
    阶段1  双侧正常推进, 产生匹配, 水位交错前进
    阶段2  R 侧声明空闲; L 侧继续推进, 两侧状态被逐步回收(内存有界)
    阶段3  R 侧恢复: 补发旧记录撞上左侧已回收状态 -> 拒收;
           新数据正常连接; 另演示低于本侧水位的拒收
快照点:  在处理完事件 18(水位 L=80)之后, 即 R 侧仍空闲、H_L=70 时。
"""
from __future__ import annotations

from .events import Active, Data, Idle, Watermark
from .rules import LEFT as L, RIGHT as R, Window

WINDOW = Window(lower=-5, upper=10)

# 快照点: 在处理完 events[18] 之后做快照(即 events[19] 之前)
SNAPSHOT_BEFORE_IDX = 19


def build_scenario():
    """返回 (items, snapshot_before_idx); items 为 ('phase', 标题) 或 ('event', 事件)。"""
    items = []

    def phase(t):
        items.append(("phase", t))

    def ev(e):
        items.append(("event", e))

    phase("阶段 1: 双侧正常推进")
    ev(Watermark(L, 0))                                   # 0
    ev(Watermark(R, 0))                                   # 1
    ev(Data("L1", L, "a", 10))                            # 2
    ev(Data("R1", R, "a", 12))                            # 3   匹配 L1
    ev(Data("L2", L, "a", 20))                            # 4
    ev(Data("R2", R, "a", 18))                            # 5   匹配 L1, L2
    ev(Data("L3", L, "b", 22))                            # 6
    ev(Watermark(L, 30))                                  # 7   时钟被 W_R=0 卡住
    ev(Data("R3", R, "b", 25))                            # 8   匹配 L3
    ev(Watermark(R, 28))                                  # 9   时钟=28: 回收 L1, R1, R2

    phase("阶段 2: R 侧空闲, L 侧继续推进 —— 状态被回收, 内存有界")
    ev(Idle(R, 1))                                        # 10  R 水位退出清理时钟
    ev(Data("L4", L, "a", 35))                            # 11
    ev(Data("L5", L, "a", 45))                            # 12
    ev(Watermark(L, 50))                                  # 13  时钟=50: 回收 L2,L3,L4,R3
    ev(Data("L6", L, "a", 55))                            # 14
    ev(Data("L7", L, "b", 60))                            # 15
    ev(Watermark(L, 70))                                  # 16  时钟=70: 回收 L5,L6
    ev(Data("L8", L, "a", 75))                            # 17
    ev(Watermark(L, 80))                                  # 18  时钟=80: 回收 L7  ★ 快照点
    ev(Data("L9", L, "b", 87))                            # 19

    phase("阶段 3: R 侧恢复 —— 补发撞上已回收的左侧状态")
    ev(Active(R, 1))                                      # 20  恢复边界: r.ts >= 80
    ev(Data("R4", R, "a", 30, "补发"))                     # 21  撞上回收 -> 拒收
    ev(Data("R5", R, "b", 42, "补发"))                     # 22  撞上回收 -> 拒收
    ev(Data("R6", R, "a", 82))                            # 23  新数据 -> 匹配 L8
    ev(Watermark(R, 95))                                  # 24  时钟仍被 W_L=80 卡住
    ev(Data("R7", R, "a", 90))                            # 25  低于本侧水位 -> 拒收
    ev(Data("L10", L, "b", 92))                           # 26
    ev(Data("R8", R, "b", 97))                            # 27  匹配 L9, L10
    ev(Watermark(L, 100))                                 # 28  时钟=95: 回收 L8, R6
    ev(Watermark(R, 100))                                 # 29  时钟=100: 回收 L9

    return items, SNAPSHOT_BEFORE_IDX


def scenario_events():
    items, snap = build_scenario()
    return [e for kind, e in items if kind == "event"], snap
