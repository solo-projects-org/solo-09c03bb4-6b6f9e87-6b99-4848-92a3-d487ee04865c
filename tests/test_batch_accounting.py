"""合批核算纯函数测试：原有有效单只扫一遍、渐进前缀与暴力预言机一致。"""

from __future__ import annotations

import random

import pytest

from app.accounting import (
    AreaBreakdown,
    InspectionAreaInput,
    Rectangle,
    compute_areas,
    compute_batch_areas,
)


def order(seq: int, x1, y1, x2, y2, verdict: str) -> InspectionAreaInput:
    return InspectionAreaInput(
        seq=seq, rect=Rectangle(x1, y1, x2, y2), verdict=verdict
    )


def brute_force(length: int, width: int, orders: list[InspectionAreaInput]):
    pa = ra = ui = 0
    for x in range(length):
        for y in range(width):
            winner = None
            for o in orders:
                r = o.rect
                if r.x1 <= x and x + 1 <= r.x2 and r.y1 <= y and y + 1 <= r.y2:
                    if winner is None or o.seq > winner.seq:
                        winner = o
            if winner is None:
                ui += 1
            elif winner.verdict == "pass":
                pa += 1
            else:
                ra += 1
    return pa, ra, ui


def _triple(bd: AreaBreakdown) -> tuple[int, int, int]:
    return bd.pass_area_mm2, bd.repaint_area_mm2, bd.uninspected_area_mm2


def test_empty_batch_returns_base_snapshot():
    # 没有新单：结果只含基准一个元素，与 compute_areas 等价。
    base = [order(1, 0, 0, 100, 50, "pass")]
    res = compute_batch_areas(100, 50, base, [], base_active_count=1)
    assert len(res.progress) == 1
    assert _triple(res.final) == (5000, 0, 0)
    assert res.active_order_counts == (1,)
    assert _triple(res.final) == _triple(compute_areas(100, 50, base))


def test_single_new_order_matches_legacy_compute():
    base = [order(1, 0, 0, 1000, 500, "pass")]
    new = [order(2, 100, 100, 400, 300, "repaint")]
    res = compute_batch_areas(1000, 500, base, new, base_active_count=1)
    expected = _triple(compute_areas(1000, 500, base + new))
    assert _triple(res.final) == expected == (440_000, 60_000, 0)
    assert res.active_order_counts == (2,)


def test_progress_prefixes_match_oracle_step_by_step():
    # 基准：seq1 整板合格；本批 3 张按入队顺序（序号故意乱序）叠加。
    length, width = 100, 100
    base = [order(1, 0, 0, length, width, "pass")]
    new = [
        order(5, 10, 10, 40, 40, "repaint"),   # 入队第 1，高序号
        order(2, 0, 0, 20, 20, "repaint"),     # 入队第 2，低序号不能覆盖 seq5
        order(9, 30, 30, 60, 60, "pass"),      # 入队第 3
    ]
    res = compute_batch_areas(length, width, base, new, base_active_count=1)

    assert len(res.progress) == 3
    cumulative = list(base)
    for k, new_order in enumerate(new):
        cumulative.append(new_order)
        expected = brute_force(length, width, cumulative)
        assert _triple(res.progress[k]) == expected
        assert res.active_order_counts[k] == 1 + (k + 1)
    # 最终汇总同样与旧实现一致。
    assert _triple(res.final) == _triple(compute_areas(length, width, base + new))
    # 每一步三块面积都铺满整板。
    for bd in res.progress:
        assert bd.total_area_mm2 == length * width


def test_batch_with_only_uncovered_low_seq_keeps_base_verdict():
    # 基准 seq8 返涂整板；本批迟到低序号 seq2 合格整板 -> 不能改判。
    base = [order(8, 0, 0, 50, 50, "repaint")]
    new = [order(2, 0, 0, 50, 50, "pass")]
    res = compute_batch_areas(50, 50, base, new, base_active_count=1)
    assert _triple(res.final) == (0, 2500, 0)
    assert _triple(res.progress[0]) == (0, 2500, 0)


@pytest.mark.parametrize("seed", range(20))
def test_random_batches_match_brute_force_at_every_prefix(seed):
    rnd = random.Random(seed)
    length = rnd.randint(10, 50)
    width = rnd.randint(10, 50)
    n_base = rnd.randint(0, 8)
    n_new = rnd.randint(1, 10)
    base = []
    for seq in range(1, n_base + 1):
        x1 = rnd.randint(0, length - 2)
        y1 = rnd.randint(0, width - 2)
        base.append(order(
            seq, x1, y1,
            rnd.randint(x1 + 1, length), rnd.randint(y1 + 1, width),
            rnd.choice(["pass", "repaint"]),
        ))
    # 新单序号与基准错开且彼此唯一，但入队顺序刻意打乱。
    new_seqs = list(range(n_base + 1, n_base + 1 + n_new))
    rnd.shuffle(new_seqs)
    new = []
    for seq in new_seqs:
        x1 = rnd.randint(0, length - 2)
        y1 = rnd.randint(0, width - 2)
        new.append(order(
            seq, x1, y1,
            rnd.randint(x1 + 1, length), rnd.randint(y1 + 1, width),
            rnd.choice(["pass", "repaint"]),
        ))

    res = compute_batch_areas(length, width, base, new, base_active_count=n_base)
    cumulative = list(base)
    for k, new_order in enumerate(new):
        cumulative.append(new_order)
        assert _triple(res.progress[k]) == brute_force(length, width, cumulative)
        assert res.active_order_counts[k] == n_base + k + 1
    assert _triple(res.final) == _triple(compute_areas(length, width, base + new))


def test_batch_scans_base_coverage_only_once():
    """用计数矩形证明：基准单的 covers_cell 在整批核算中只被调用一次/格。"""
    class CountingRect(Rectangle):
        calls = 0

        def covers_cell(self, xa, xb, ya, yb):  # noqa: D401
            CountingRect.calls += 1
            return super().covers_cell(xa, xb, ya, yb)

    base = [InspectionAreaInput(
        seq=1, rect=CountingRect(0, 0, 10, 10), verdict="pass")]
    new = [
        order(2, 0, 0, 5, 5, "repaint"),
        order(3, 5, 5, 10, 10, "repaint"),
        order(4, 2, 2, 8, 8, "pass"),
    ]
    res = compute_batch_areas(10, 10, base, new, base_active_count=1)
    # 网格只有 4 个原子格（0,2,5,8,10 共 5 条 x/y 线 -> 16 格），
    # 基准单对每个格恰好判定一次，不随本批单数量增长。
    assert CountingRect.calls == 16
    assert len(res.progress) == 3
    assert _triple(res.final) == _triple(compute_areas(10, 10, base + new))


def test_batch_rejects_invalid_rectangle():
    with pytest.raises(Exception):
        compute_batch_areas(
            10, 10, [], [order(1, 0, 0, 11, 10, "pass")], base_active_count=0
        )
