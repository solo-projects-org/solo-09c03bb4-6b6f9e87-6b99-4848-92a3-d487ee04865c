"""钢板涂层面积核算（纯函数，不依赖数据库 / Web 框架，便于单测与复核）。

规则
----
* 坐标单位为整数毫米，原点取钢板一角，矩形范围为半开区间
  ``[x1, x2) × [y1, y2)``（边界线本身面积为 0，开闭不影响结果）。
* 每张检验单给出板内唯一的检验序号 ``seq`` 与结论 ``pass``（合格）/
  ``repaint``（返涂）。
* 同一位置被多张**仍有效**（active）检验单覆盖时，采用 ``seq`` 最大的
  那张单的结论。核算只按序号排序，与补录到达先后无关——迟到的高序号单
  同样按序号“插队”生效。
* 没有任何有效单覆盖的区域记为未检（uninspected）。

实现：把所有矩形边界（含钢板 0 与长宽）做坐标压缩，得到若干原子格；
每个原子格内部不存在任何矩形边界，因此只需找出覆盖该格的最大序号单，
格面积 ``dx * dy`` 整体归入其结论。整数毫米坐标保证所有面积均为整数。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

VERDICT_PASS = "pass"
VERDICT_REPAINT = "repaint"
VALID_VERDICTS = (VERDICT_PASS, VERDICT_REPAINT)


class AccountingError(ValueError):
    """核算无法进行（坐标非法、结论未知、分区面积不平）。"""


@dataclass(frozen=True, slots=True)
class Rectangle:
    x1: int
    y1: int
    x2: int
    y2: int

    def covers_cell(self, xa: int, xb: int, ya: int, yb: int) -> bool:
        """原子格 ``[xa, xb) × [ya, yb)`` 是否被本矩形完整覆盖。"""
        return self.x1 <= xa and xb <= self.x2 and self.y1 <= ya and yb <= self.y2

    @property
    def area_mm2(self) -> int:
        return (self.x2 - self.x1) * (self.y2 - self.y1)


@dataclass(frozen=True, slots=True)
class InspectionAreaInput:
    seq: int
    rect: Rectangle
    verdict: str


@dataclass(frozen=True, slots=True)
class AreaBreakdown:
    pass_area_mm2: int
    repaint_area_mm2: int
    uninspected_area_mm2: int

    @property
    def total_area_mm2(self) -> int:
        return (
            self.pass_area_mm2
            + self.repaint_area_mm2
            + self.uninspected_area_mm2
        )

    def as_dict(self) -> dict[str, int]:
        return {
            "pass_area_mm2": self.pass_area_mm2,
            "repaint_area_mm2": self.repaint_area_mm2,
            "uninspected_area_mm2": self.uninspected_area_mm2,
            "total_area_mm2": self.total_area_mm2,
        }


@dataclass(frozen=True, slots=True)
class BatchAreaResult:
    """一批补录的渐进核算结果。

    ``progress[k]`` 是“原有有效单 + 本批按入队顺序的前 k+1 张获准单”
    生效后的三块面积；``active_order_counts[k]`` 是同一时刻的有效单数。
    最后一个元素即本批提交后的最终汇总。
    """

    progress: tuple[AreaBreakdown, ...]
    active_order_counts: tuple[int, ...]

    @property
    def final(self) -> AreaBreakdown:
        return self.progress[-1]


def validate_rectangle(length_mm: int, width_mm: int, rect: Rectangle) -> None:
    """校验矩形是板内的非退化整数矩形；非法时抛 :class:`AccountingError`。"""
    if (
        not isinstance(length_mm, int)
        or isinstance(length_mm, bool)
        or not isinstance(width_mm, int)
        or isinstance(width_mm, bool)
        or length_mm <= 0
        or width_mm <= 0
    ):
        raise AccountingError(f"钢板长宽必须为正整数毫米，收到 {length_mm!r}×{width_mm!r}")
    coords = (rect.x1, rect.y1, rect.x2, rect.y2)
    if any(not isinstance(c, int) or isinstance(c, bool) for c in coords):
        raise AccountingError(f"矩形坐标必须全部为整数毫米，收到 {coords!r}")
    if rect.x2 <= rect.x1 or rect.y2 <= rect.y1:
        raise AccountingError(
            f"矩形必须满足 x2>x1 且 y2>y1，收到 "
            f"x=[{rect.x1},{rect.x2}] y=[{rect.y1},{rect.y2}]"
        )
    if rect.x1 < 0 or rect.y1 < 0 or rect.x2 > length_mm or rect.y2 > width_mm:
        raise AccountingError(
            f"矩形超出钢板范围：板 {length_mm}×{width_mm}，"
            f"矩形 x=[{rect.x1},{rect.x2}] y=[{rect.y1},{rect.y2}]"
        )


def compute_areas(
    length_mm: int,
    width_mm: int,
    orders: Sequence[InspectionAreaInput],
) -> AreaBreakdown:
    """按“仍有效 + 序号最大优先”核算三块面积（平方毫米，整数）。"""
    if length_mm <= 0 or width_mm <= 0:
        raise AccountingError("钢板长宽必须为正整数")

    x_coords: set[int] = {0, length_mm}
    y_coords: set[int] = {0, width_mm}
    for order in orders:
        validate_rectangle(length_mm, width_mm, order.rect)
        if order.verdict not in VALID_VERDICTS:
            raise AccountingError(f"未知结论 {order.verdict!r}，应为 {VALID_VERDICTS}")
        x_coords.add(order.rect.x1)
        x_coords.add(order.rect.x2)
        y_coords.add(order.rect.y1)
        y_coords.add(order.rect.y2)

    xs = sorted(x_coords)
    ys = sorted(y_coords)

    pass_area = 0
    repaint_area = 0
    uninspected_area = 0

    for i in range(len(xs) - 1):
        xa, xb = xs[i], xs[i + 1]
        dx = xb - xa
        if dx <= 0:
            continue
        for j in range(len(ys) - 1):
            ya, yb = ys[j], ys[j + 1]
            dy = yb - ya
            if dy <= 0:
                continue
            cell_area = dx * dy

            winner: InspectionAreaInput | None = None
            for order in orders:
                if order.rect.covers_cell(xa, xb, ya, yb):
                    # 序号板内唯一；严格大于即可，取到的就是最大序号。
                    if winner is None or order.seq > winner.seq:
                        winner = order

            if winner is None:
                uninspected_area += cell_area
            elif winner.verdict == VERDICT_PASS:
                pass_area += cell_area
            else:
                repaint_area += cell_area

    breakdown = AreaBreakdown(pass_area, repaint_area, uninspected_area)
    if breakdown.total_area_mm2 != length_mm * width_mm:
        # 坐标压缩划分理应恰好铺满整板；不相等说明核算逻辑被破坏，宁可失败。
        raise AccountingError(
            f"核算面积不平：合计 {breakdown.total_area_mm2} != 板面积 "
            f"{length_mm * width_mm}"
        )
    return breakdown


def compute_batch_areas(
    length_mm: int,
    width_mm: int,
    base_orders: Sequence[InspectionAreaInput],
    new_orders: Sequence[InspectionAreaInput],
    base_active_count: int,
) -> BatchAreaResult:
    """一批补录只算一遍原有有效单覆盖，并给出按入队顺序的渐进面积。

    规则与 :func:`compute_areas` 完全一致（仍有效单中序号最大者胜），
    只是为同板合批做了两处复用：

    1. 坐标压缩网格只建一次（边界同时取板界、原有有效单与本批新单的矩形）。
    2. 每个原子格上**原有有效单的覆盖只扫描一遍**，得到基准 winner；本批
       新单按入队顺序依次“叠加”，每个前缀只需在基准 winner 与已入队新单
       之间比较序号，不再重复扫描原有有效单。

    返回的 ``progress[k]`` 表示算到本批第 k 张获准单（含）时的三块面积，
    供每张获准单的回执使用；最后一个元素即整批提交后的最终汇总。
    ``new_orders`` 为空时返回仅含基准状态的单元素结果。
    """
    if length_mm <= 0 or width_mm <= 0:
        raise AccountingError("钢板长宽必须为正整数")

    x_coords: set[int] = {0, length_mm}
    y_coords: set[int] = {0, width_mm}
    for order in list(base_orders) + list(new_orders):
        validate_rectangle(length_mm, width_mm, order.rect)
        if order.verdict not in VALID_VERDICTS:
            raise AccountingError(f"未知结论 {order.verdict!r}，应为 {VALID_VERDICTS}")
        x_coords.add(order.rect.x1)
        x_coords.add(order.rect.x2)
        y_coords.add(order.rect.y1)
        y_coords.add(order.rect.y2)

    xs = sorted(x_coords)
    ys = sorted(y_coords)

    # 每个原子格记录：坐标、当前 winner、格面积。基准 winner 只算这一遍，
    # 后续本批新单逐张叠加时只与格上当前 winner 比较，不再回扫原有有效单。
    cells: list[dict[str, object]] = []
    buckets = [0, 0, 0]  # pass / repaint / uninspected

    for i in range(len(xs) - 1):
        xa, xb = xs[i], xs[i + 1]
        dx = xb - xa
        if dx <= 0:
            continue
        for j in range(len(ys) - 1):
            ya, yb = ys[j], ys[j + 1]
            dy = yb - ya
            if dy <= 0:
                continue
            cell_area = dx * dy

            # —— 全批唯一一遍“原有有效单覆盖”扫描 ——
            winner: InspectionAreaInput | None = None
            for order in base_orders:
                if order.rect.covers_cell(xa, xb, ya, yb):
                    if winner is None or order.seq > winner.seq:
                        winner = order

            bucket = 2 if winner is None else (0 if winner.verdict == VERDICT_PASS else 1)
            buckets[bucket] += cell_area
            cells.append({
                "xa": xa, "xb": xb, "ya": ya, "yb": yb,
                "area": cell_area, "winner": winner,
            })

    def snapshot() -> AreaBreakdown:
        breakdown = AreaBreakdown(buckets[0], buckets[1], buckets[2])
        if breakdown.total_area_mm2 != length_mm * width_mm:
            raise AccountingError(
                f"核算面积不平：合计 {breakdown.total_area_mm2} != 板面积 "
                f"{length_mm * width_mm}"
            )
        return breakdown

    if not new_orders:
        return BatchAreaResult((snapshot(),), (base_active_count,))

    progress: list[AreaBreakdown] = []
    active_counts: list[int] = []
    active_count = base_active_count

    # 本批新单按入队顺序逐张叠加；每张单只与各格当前 winner 比较一次。
    for order in new_orders:
        active_count += 1
        for cell in cells:
            current = cell["winner"]  # type: InspectionAreaInput | None
            if current is not None and order.seq <= current.seq:
                continue
            if not order.rect.covers_cell(
                cell["xa"], cell["xb"], cell["ya"], cell["yb"]
            ):
                continue
            old_bucket = 2 if current is None else (
                0 if current.verdict == VERDICT_PASS else 1
            )
            new_bucket = 0 if order.verdict == VERDICT_PASS else 1
            if new_bucket != old_bucket:
                buckets[old_bucket] -= cell["area"]
                buckets[new_bucket] += cell["area"]
            cell["winner"] = order
        progress.append(snapshot())
        active_counts.append(active_count)

    return BatchAreaResult(tuple(progress), tuple(active_counts))

