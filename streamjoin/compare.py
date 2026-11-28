"""逐项对照: 流式算子输出 vs 离线参照实现输出, 外加可核对性不变量。
"""
from __future__ import annotations

from dataclasses import astuple, dataclass, field

from . import rules
from .events import Accept, Data, Eviction, Match, Notice, Reject
from .offline import OfflineResult
from .operator import RunResult
from .rules import Window

_KINDS = [
    ("接受 Accept", Accept, "accepts"),
    ("匹配 Match", Match, "matches"),
    ("拒收 Reject", Reject, "rejects"),
    ("回收 Eviction", Eviction, "evictions"),
    ("通知 Notice", Notice, "notices"),
]


@dataclass
class Report:
    ok: bool = True
    lines: list = field(default_factory=list)

    def add(self, line: str):
        self.lines.append(line)

    def fail(self, line: str):
        self.ok = False
        self.lines.append("✗ " + line)


def _split(outputs):
    bags = {cls: [] for _, cls, _ in _KINDS}
    for o in outputs:
        bags[type(o)].append(o)
    return bags


def _canon(items):
    """规范排序(Notice 的 resume_min_ts 可能为 None, 用哨兵代替)。"""
    def key(x):
        return tuple(-(10**19) if v is None else v for v in astuple(x))
    return sorted(items, key=key)


def compare_results(events, window: Window,
                    stream: RunResult, offline: OfflineResult) -> Report:
    rep = Report()
    sbags = _split(stream.outputs)

    # ---- 1. 五类输出逐项对照 ----
    for label, cls, attr in _KINDS:
        s, o = _canon(sbags[cls]), _canon(getattr(offline, attr))
        if s == o:
            rep.add(f"✓ {label}: {len(s)} 项, 流式与离线逐项一致")
        else:
            rep.fail(f"{label}: 流式 {len(s)} 项 != 离线 {len(o)} 项")
            for x in [x for x in s if x not in o][:3]:
                rep.add(f"    仅流式有: {x}")
            for x in [x for x in o if x not in s][:3]:
                rep.add(f"    仅离线有: {x}")

    # ---- 2. 不变量: 每条数据要么被接受要么被拒收, 恰好一次 ----
    data_rids = [e.rid for e in events if isinstance(e, Data)]
    acc_rids = [a.rid for a in sbags[Accept]]
    rej_rids = [r.rid for r in sbags[Reject]]
    if sorted(acc_rids + rej_rids) == sorted(data_rids) \
            and not (set(acc_rids) & set(rej_rids)):
        rep.add(f"✓ 账目闭合: {len(data_rids)} 条数据 = "
                f"{len(acc_rids)} 接受 + {len(rej_rids)} 拒收, 无遗漏无重复")
    else:
        rep.fail("账目不闭合: 存在既未接受也未拒收、或重复分类的数据")

    # ---- 3. 不变量: 每条匹配都可独立核对 ----
    acc_set = set(acc_rids)
    bad = [m for m in sbags[Match]
           if not rules.matches(m.l_ts, m.r_ts, window)
           or m.l_rid not in acc_set or m.r_rid not in acc_set]
    if not bad:
        rep.add(f"✓ 可核对: {len(sbags[Match])} 条匹配全部满足连接条件, "
                f"且两侧记录均已被接受")
    else:
        rep.fail(f"存在不可核对的匹配: {bad[:3]}")

    # ---- 4. 不变量: 保留状态三方一致(算子 = 离线 = 已接受-已回收) ----
    evicted = {e.rid for e in sbags[Eviction]}
    ts_of = {e.rid: e.ts for e in events if isinstance(e, Data)}
    side_of = {e.rid: e.side for e in events if isinstance(e, Data)}
    expect = sorted((side_of[r], r, ts_of[r])
                    for r in acc_rids if r not in evicted)
    if stream.final_state == offline.retained == expect:
        rep.add(f"✓ 保留状态一致: 结束时保留 {len(expect)} 条, "
                f"已回收 {len(evicted)} 条(每条都有回收原因)")
    else:
        rep.fail(f"保留状态不一致: 算子={stream.final_state} "
                 f"离线={offline.retained} 推算={expect}")

    return rep
