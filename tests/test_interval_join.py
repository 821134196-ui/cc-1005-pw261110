"""区间连接算子测试:

* 手工推算的黄金场景断言(钉住规则语义本身)
* 协议违规处理
* 快照/恢复等价(任意切分点, 含序列化往返)
* 随机日志的差分测试: 流式算子 vs 离线参照实现, 逐项对照 + 不变量
"""
import pickle
import random
import unittest

from streamjoin import rules
from streamjoin.compare import compare_results
from streamjoin.events import (
    Accept, Active, Data, Eviction, Idle, Match, Notice, Reject, Watermark,
)
from streamjoin.offline import run_offline
from streamjoin.operator import (
    IntervalJoinOperator, ProtocolError, run_streaming,
)
from streamjoin.rules import LEFT as L, RIGHT as R, Window
from streamjoin.scenario import WINDOW, scenario_events


def kinds(outputs, cls):
    return [o for o in outputs if isinstance(o, cls)]


# ---------------------------------------------------------------- 规则本身

class TestRules(unittest.TestCase):
    def test_match_condition_closed_interval(self):
        w = Window(lower=-5, upper=10)
        self.assertTrue(rules.matches(10, 5, w))    # 下界(负 lower)取等
        self.assertTrue(rules.matches(10, 20, w))   # 上界取等
        self.assertFalse(rules.matches(10, 4, w))
        self.assertFalse(rules.matches(10, 21, w))

    def test_positive_lower(self):
        w = Window(lower=2, upper=5)
        self.assertFalse(rules.matches(10, 11, w))
        self.assertTrue(rules.matches(10, 12, w))
        self.assertTrue(rules.matches(10, 15, w))
        self.assertFalse(rules.matches(10, 16, w))

    def test_horizons(self):
        w = Window(lower=-5, upper=10)
        self.assertEqual(rules.left_horizon(80, w), 70)    # H_L = 时钟 - upper
        self.assertEqual(rules.right_horizon(80, w), 75)   # H_R = 时钟 + lower

    def test_invalid_window(self):
        with self.assertRaises(ValueError):
            Window(lower=6, upper=5)


# ---------------------------------------------------------------- 黄金场景

class TestScenarioGolden(unittest.TestCase):
    """对 scenario 的手工推算结果逐项钉死(详见 scenario.py 注释)。"""

    @classmethod
    def setUpClass(cls):
        cls.events, cls.snap_idx = scenario_events()
        cls.res = run_streaming(cls.events, WINDOW)
        cls.outs = cls.res.outputs

    def test_accept_reject_accounting(self):
        accepts = kinds(self.outs, Accept)
        rejects = kinds(self.outs, Reject)
        self.assertEqual(len(accepts), 15)          # L1..L10 + R1,R2,R3,R6,R8
        self.assertEqual(len(rejects), 3)           # R4, R5, R7
        data = [e for e in self.events if isinstance(e, Data)]
        self.assertEqual(len(data), 18)
        self.assertEqual(sorted([a.rid for a in accepts] + [r.rid for r in rejects]),
                         sorted(d.rid for d in data))

    def test_resend_hits_reclaimed_state(self):
        """核心演示: R 侧恢复后补发的 R4/R5 撞上左侧已回收状态。"""
        rejects = {r.rid: r for r in kinds(self.outs, Reject)}
        r4, r5 = rejects["R4"], rejects["R5"]
        for r in (r4, r5):
            self.assertEqual(r.reason, rules.STATE_RECLAIMED)
            self.assertEqual(r.boundary, 70)        # 左侧回收界 H_L=70
        # R7 是另一类迟到: 低于本侧水位
        r7 = rejects["R7"]
        self.assertEqual(r7.reason, rules.BELOW_OWN_WATERMARK)
        self.assertEqual(r7.boundary, 95)

    def test_recovery_boundary_notice(self):
        notices = kinds(self.outs, Notice)
        self.assertEqual([(n.kind, n.side, n.epoch) for n in notices],
                         [("idle", R, 1), ("active", R, 1)])
        active = notices[1]
        # 恢复边界: r.ts >= max(W_R + 1, H_L + upper) = max(29, 80) = 80
        self.assertEqual(active.resume_min_ts, 80)

    def test_matches(self):
        got = {(m.l_rid, m.r_rid) for m in kinds(self.outs, Match)}
        self.assertEqual(got, {("L1", "R1"), ("L1", "R2"), ("L2", "R2"),
                               ("L3", "R3"), ("L8", "R6"), ("L9", "R8"),
                               ("L10", "R8")})

    def test_evictions_with_reasons(self):
        evs = kinds(self.outs, Eviction)
        self.assertEqual(len(evs), 13)
        by_rid = {e.rid: e for e in evs}
        # 空闲期间, L 侧持续推进触发回收(时钟=50/70/80)
        self.assertEqual((by_rid["L2"].horizon, by_rid["L2"].clock), (40, 50))
        self.assertEqual((by_rid["L5"].horizon, by_rid["L5"].clock), (60, 70))
        self.assertEqual((by_rid["L7"].horizon, by_rid["L7"].clock), (70, 80))
        # 边界值取等时保留: L9@85 在 H_L=85 时不回收, 到 H_L=90 才回收
        self.assertEqual((by_rid["L9"].horizon, by_rid["L9"].clock), (90, 100))

    def test_final_state_and_bounded_memory(self):
        self.assertEqual(self.res.final_state, [(L, "L10", 92), (R, "R8", 97)])
        # 左侧共 10 条数据, 空闲期间持续推进, 缓冲峰值远小于总量
        self.assertLessEqual(self.res.max_buffered[L], 4)
        self.assertLessEqual(self.res.max_buffered[R], 3)

    def test_offline_agrees_on_scenario(self):
        offline = run_offline(self.events, WINDOW)
        rep = compare_results(self.events, WINDOW, self.res, offline)
        self.assertTrue(rep.ok, "\n".join(rep.lines))


# ---------------------------------------------------------------- 协议违规

class TestProtocol(unittest.TestCase):
    def setUp(self):
        self.op = IntervalJoinOperator(Window(-5, 10))

    def test_watermark_regression(self):
        self.op.process(Watermark(L, 5))
        with self.assertRaises(ProtocolError):
            self.op.process(Watermark(L, 4))

    def test_double_idle(self):
        self.op.process(Idle(L, 1))
        with self.assertRaises(ProtocolError):
            self.op.process(Idle(L, 2))

    def test_active_without_idle(self):
        with self.assertRaises(ProtocolError):
            self.op.process(Active(L, 1))

    def test_epoch_mismatch(self):
        self.op.process(Idle(L, 1))
        with self.assertRaises(ProtocolError):
            self.op.process(Active(L, 2))

    def test_data_while_idle_rejected(self):
        self.op.process(Watermark(L, 0))
        self.op.process(Idle(L, 1))
        outs = self.op.process(Data("x", L, "a", 10))
        self.assertEqual(len(outs), 1)
        self.assertEqual(outs[0].reason, rules.WHILE_IDLE)


# ---------------------------------------------------------------- 快照/恢复

class TestSnapshotRestore(unittest.TestCase):
    def _run_split(self, events, window, cut):
        op = IntervalJoinOperator(window)
        outs = []
        for e in events[:cut]:
            outs.extend(op.process(e))
        snap = pickle.loads(pickle.dumps(op.snapshot()))   # 序列化往返
        op2 = IntervalJoinOperator.restore(snap)
        for e in events[cut:]:
            outs.extend(op2.process(e))
        return outs

    def test_scenario_every_split(self):
        events, _ = scenario_events()
        want = run_streaming(events, WINDOW).outputs
        for cut in range(len(events) + 1):
            with self.subTest(cut=cut):
                self.assertEqual(self._run_split(events, WINDOW, cut), want)

    def test_resend_still_rejected_after_restore(self):
        """在 R 侧空闲深处做快照恢复, 补发仍撞上(快照里保留的)回收界。"""
        events, snap_idx = scenario_events()
        outs = self._run_split(events, WINDOW, snap_idx)
        rejects = {r.rid: r for r in kinds(outs, Reject)}
        self.assertEqual(rejects["R4"].reason, rules.STATE_RECLAIMED)
        self.assertEqual(rejects["R4"].boundary, 70)


# ---------------------------------------------------------------- 随机差分

def gen_events(rng, n):
    """生成协议合法(但含受控违规数据)的随机日志:
    水位单调、epoch 配对; 数据可低于水位、可在空闲期违规到达、可在恢复后补发。"""
    W = {L: 0, R: 0}
    idle = {L: False, R: False}
    epoch = {L: 0, R: 0}
    cnt = {L: 0, R: 0}
    evs = [Watermark(L, 0), Watermark(R, 0)]
    resumed = []

    def rid(s):
        cnt[s] += 1
        return f"{s}{cnt[s]}"

    for _ in range(n):
        if resumed and rng.random() < 0.6:      # 恢复后补发: 很可能撞上回收界
            s = resumed.pop()
            evs.append(Data(rid(s), s, rng.choice("abc"),
                            W[s] + rng.randint(1, 12), "补发"))
            continue
        x = rng.random()
        s = rng.choice((L, R))
        if x < 0.50:                            # 普通数据(可略低于水位)
            if idle[s]:
                continue
            evs.append(Data(rid(s), s, rng.choice("abc"),
                            W[s] + rng.randint(-4, 30)))
        elif x < 0.72:                          # 水位推进(偶有大跳, 制造回收)
            W[s] += rng.choice([0, 1, 2, 5, 20, 80])
            evs.append(Watermark(s, W[s]))
        elif x < 0.82:                          # 声明空闲
            if not idle[s]:
                idle[s] = True
                epoch[s] += 1
                evs.append(Idle(s, epoch[s]))
        elif x < 0.94:                          # 恢复
            if idle[s]:
                idle[s] = False
                evs.append(Active(s, epoch[s]))
                resumed.append(s)
        else:                                   # 空闲期违规数据
            if idle[s]:
                evs.append(Data(rid(s), s, rng.choice("abc"),
                                W[s] + rng.randint(1, 5)))
    return evs


class TestDifferential(unittest.TestCase):
    def test_streaming_vs_offline_random(self):
        for seed in range(120):
            rng = random.Random(seed)
            window = Window(lower=rng.choice([-5, -2, 0, 2]),
                            upper=rng.choice([3, 10]))
            events = gen_events(rng, 220)
            stream = run_streaming(events, window)
            offline = run_offline(events, window)
            rep = compare_results(events, window, stream, offline)
            with self.subTest(seed=seed, window=window):
                self.assertTrue(rep.ok, "\n".join(rep.lines))

    def test_streaming_vs_offline_large(self):
        rng = random.Random(999)
        window = Window(lower=-5, upper=10)
        events = gen_events(rng, 3000)
        stream = run_streaming(events, window)
        offline = run_offline(events, window)
        rep = compare_results(events, window, stream, offline)
        self.assertTrue(rep.ok, "\n".join(rep.lines))

    def test_snapshot_restore_random(self):
        for seed in range(200, 230):
            rng = random.Random(seed)
            window = Window(lower=rng.choice([-5, -2, 0]),
                            upper=rng.choice([3, 10]))
            events = gen_events(rng, 150)
            want = run_streaming(events, window).outputs
            for _ in range(2):
                cut = rng.randrange(len(events) + 1)
                op = IntervalJoinOperator(window)
                outs = []
                for e in events[:cut]:
                    outs.extend(op.process(e))
                snap = pickle.loads(pickle.dumps(op.snapshot()))
                op2 = IntervalJoinOperator.restore(snap)
                for e in events[cut:]:
                    outs.extend(op2.process(e))
                with self.subTest(seed=seed, cut=cut):
                    self.assertEqual(outs, want)


if __name__ == "__main__":
    unittest.main()
