"""业务服务层：所有“写检验单 + 重算面积”都在一个 SQLite 立即事务里完成。

并发策略
--------
* 每次操作开新连接，``BEGIN IMMEDIATE`` 立刻取得写锁：同一板号（乃至同一
  数据库）的交错提交被 SQLite 串行化。
* **同板补录合批**：补录请求先进入按板号隔离的合批协调器
  （:mod:`app.batching`）。无积压时单笔成批、直接处理；已有批在核算时，
  等待中的补录合成下一批。每批只开一个立即事务，事务内先写入/退回各单据，
  再用 :func:`app.accounting.compute_batch_areas` 只扫一遍原有有效单覆盖、
  顺带产出按入队顺序的渐进面积，最后只 upsert 一次 ``plate_areas`` 一起
  commit。重号 / 越界只退回该笔；核算或写入失败则整批 rollback，获准单
  一张也不入库，面积沿用原汇总。
* WAL 下普通 GET 读取已提交的 ``plate_areas`` 不会被写事务阻塞；重算 A 板
  期间 B 板的报检/查询只在极短的写锁上等待（busy_timeout 30s）。
"""

from __future__ import annotations

import sqlite3
from typing import Any, Optional

from . import accounting
from .batching import ApiErrorLike, BatchCoordinator, BatchJob, BatchOutcome
from .db import connect
from .errors import (
    AccountingFailed,
    ApiError,
    InspectionNotFound,
    PlateAlreadyExists,
    PlateNotFound,
    SeqConflict,
    ValidationFailed,
)


# --------------------------------------------------------------------------- #
# 行 -> dict
# --------------------------------------------------------------------------- #

def _inspection_dict(row: sqlite3.Row) -> dict[str, Any]:
    data = {
        "id": row["id"],
        "plate_no": row["plate_no"],
        "seq": row["seq"],
        "x1": row["x1"],
        "y1": row["y1"],
        "x2": row["x2"],
        "y2": row["y2"],
        "verdict": row["verdict"],
        "status": row["status"],
        "note": row["note"],
        "created_at": row["created_at"],
        "cancelled_at": row["cancelled_at"],
    }
    # 兼容性别名（规范字段仍是上面的命名）。
    data["sequence"] = data["seq"]
    data["conclusion"] = data["verdict"]
    data["rect"] = {
        "x1": data["x1"], "y1": data["y1"],
        "x2": data["x2"], "y2": data["y2"],
    }
    return data


def _areas_dict(area_row: sqlite3.Row, plate_row: sqlite3.Row) -> dict[str, Any]:
    data = {
        "plate_no": area_row["plate_no"],
        "length_mm": plate_row["length_mm"],
        "width_mm": plate_row["width_mm"],
        "total_area_mm2": area_row["total_area_mm2"],
        "pass_area_mm2": area_row["pass_area_mm2"],
        "repaint_area_mm2": area_row["repaint_area_mm2"],
        "uninspected_area_mm2": area_row["uninspected_area_mm2"],
        "active_order_count": area_row["active_order_count"],
        "computed_at": area_row["computed_at"],
    }
    # 常见命名别名，方便不同核对脚本取值。
    data["qualified_area_mm2"] = data["pass_area_mm2"]
    data["pass_area"] = data["pass_area_mm2"]
    data["qualified_area"] = data["pass_area_mm2"]
    data["repaint_area"] = data["repaint_area_mm2"]
    data["rework_area_mm2"] = data["repaint_area_mm2"]
    data["untested_area_mm2"] = data["uninspected_area_mm2"]
    data["uninspected_area"] = data["uninspected_area_mm2"]
    data["untested_area"] = data["uninspected_area_mm2"]
    return data


def _get_plate_row(conn: sqlite3.Connection, plate_no: str) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM plates WHERE plate_no = ?", (plate_no,)
    ).fetchone()
    if row is None:
        raise PlateNotFound(plate_no)
    return row


def _get_area_row(conn: sqlite3.Connection, plate_no: str) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM plate_areas WHERE plate_no = ?", (plate_no,)
    ).fetchone()
    if row is None:  # 理论上登记时必建；兜底直接现算一次。
        raise PlateNotFound(plate_no)
    return row


def _active_orders(conn: sqlite3.Connection, plate_no: str) -> list[accounting.InspectionAreaInput]:
    rows = conn.execute(
        "SELECT seq, x1, y1, x2, y2, verdict FROM inspections "
        "WHERE plate_no = ? AND status = 'active' ORDER BY seq",
        (plate_no,),
    ).fetchall()
    return [
        accounting.InspectionAreaInput(
            seq=row["seq"],
            rect=accounting.Rectangle(
                row["x1"], row["y1"], row["x2"], row["y2"]
            ),
            verdict=row["verdict"],
        )
        for row in rows
    ]


def _recompute_and_store(
    conn: sqlite3.Connection, plate_row: sqlite3.Row
) -> dict[str, Any]:
    """在当前事务内重算并 upsert 面积，返回 AreasOut 兼容 dict。"""
    plate_no = plate_row["plate_no"]
    orders = _active_orders(conn, plate_no)
    try:
        breakdown = accounting.compute_areas(
            plate_row["length_mm"], plate_row["width_mm"], orders
        )
    except accounting.AccountingError as exc:
        # 交给上层事务回滚；不写任何新面积。
        raise AccountingFailed(f"核算失败，已沿用原数据：{exc}") from exc

    conn.execute(
        """
        INSERT INTO plate_areas
            (plate_no, pass_area_mm2, repaint_area_mm2, uninspected_area_mm2,
             total_area_mm2, active_order_count, computed_at)
        VALUES (?, ?, ?, ?, ?, ?, datetime('now'))
        ON CONFLICT(plate_no) DO UPDATE SET
            pass_area_mm2       = excluded.pass_area_mm2,
            repaint_area_mm2     = excluded.repaint_area_mm2,
            uninspected_area_mm2 = excluded.uninspected_area_mm2,
            total_area_mm2       = excluded.total_area_mm2,
            active_order_count   = excluded.active_order_count,
            computed_at          = datetime('now')
        """,
        (
            plate_no,
            breakdown.pass_area_mm2,
            breakdown.repaint_area_mm2,
            breakdown.uninspected_area_mm2,
            breakdown.total_area_mm2,
            len(orders),
        ),
    )
    area_row = _get_area_row(conn, plate_no)
    return _areas_dict(area_row, plate_row)


def _areas_from_breakdown(
    plate_row: sqlite3.Row,
    breakdown: accounting.AreaBreakdown,
    active_order_count: int,
    computed_at: str,
) -> dict[str, Any]:
    """把核算纯函数的结果组装成与 ``plate_areas`` 行同构的 AreasOut dict。

    合批事务里每个渐进前缀都用它生成回执面积；字段/别名与
    :func:`_areas_dict` 完全一致，保证响应格式不变。
    """
    data = {
        "plate_no": plate_row["plate_no"],
        "length_mm": plate_row["length_mm"],
        "width_mm": plate_row["width_mm"],
        "total_area_mm2": breakdown.total_area_mm2,
        "pass_area_mm2": breakdown.pass_area_mm2,
        "repaint_area_mm2": breakdown.repaint_area_mm2,
        "uninspected_area_mm2": breakdown.uninspected_area_mm2,
        "active_order_count": active_order_count,
        "computed_at": computed_at,
    }
    data["qualified_area_mm2"] = data["pass_area_mm2"]
    data["pass_area"] = data["pass_area_mm2"]
    data["qualified_area"] = data["pass_area_mm2"]
    data["repaint_area"] = data["repaint_area_mm2"]
    data["rework_area_mm2"] = data["repaint_area_mm2"]
    data["untested_area_mm2"] = data["uninspected_area_mm2"]
    data["uninspected_area"] = data["uninspected_area_mm2"]
    data["untested_area"] = data["uninspected_area_mm2"]
    return data


def _plate_snapshot(conn: sqlite3.Connection, plate_row: sqlite3.Row) -> dict[str, Any]:
    areas = _areas_dict(_get_area_row(conn, plate_row["plate_no"]), plate_row)
    total_count = conn.execute(
        "SELECT COUNT(*) AS c FROM inspections WHERE plate_no = ?",
        (plate_row["plate_no"],),
    ).fetchone()["c"]
    active_count = conn.execute(
        "SELECT COUNT(*) AS c FROM inspections WHERE plate_no = ? AND status = 'active'",
        (plate_row["plate_no"],),
    ).fetchone()["c"]
    return {
        "plate_no": plate_row["plate_no"],
        "length_mm": plate_row["length_mm"],
        "width_mm": plate_row["width_mm"],
        "created_at": plate_row["created_at"],
        "updated_at": plate_row["updated_at"],
        "inspection_count": total_count,
        "active_inspection_count": active_count,
        "areas": areas,
    }


def _run_write(db_path: Optional[str], fn) -> Any:
    """开连接、立即事务、执行 fn(conn)，成功提交、异常回滚并关闭。"""
    conn = connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        result = fn(conn)
        conn.commit()
        return result
    except Exception:
        try:
            conn.rollback()
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


# --------------------------------------------------------------------------- #
# 钢板登记 / 查询
# --------------------------------------------------------------------------- #

def register_plate(
    plate_no: str,
    length_mm: int,
    width_mm: int,
    db_path: Optional[str] = None,
) -> dict[str, Any]:
    def work(conn: sqlite3.Connection) -> dict[str, Any]:
        existing = conn.execute(
            "SELECT 1 FROM plates WHERE plate_no = ?", (plate_no,)
        ).fetchone()
        if existing is not None:
            raise PlateAlreadyExists(plate_no)

        conn.execute(
            "INSERT INTO plates (plate_no, length_mm, width_mm) VALUES (?, ?, ?)",
            (plate_no, length_mm, width_mm),
        )
        plate_row = _get_plate_row(conn, plate_no)
        # 没有任何检验单：整板都是未检面积。与登记同一事务生效。
        _recompute_and_store(conn, plate_row)
        return _plate_snapshot(conn, plate_row)

    return _run_write(db_path, work)


def list_plates(db_path: Optional[str] = None) -> list[dict[str, Any]]:
    conn = connect(db_path)
    try:
        rows = conn.execute("SELECT * FROM plates ORDER BY created_at, plate_no").fetchall()
        return [_plate_snapshot(conn, row) for row in rows]
    finally:
        conn.close()


def get_plate(plate_no: str, db_path: Optional[str] = None) -> dict[str, Any]:
    conn = connect(db_path)
    try:
        plate_row = _get_plate_row(conn, plate_no)
        return _plate_snapshot(conn, plate_row)
    finally:
        conn.close()


def get_areas(plate_no: str, db_path: Optional[str] = None) -> dict[str, Any]:
    conn = connect(db_path)
    try:
        plate_row = _get_plate_row(conn, plate_no)
        return _areas_dict(_get_area_row(conn, plate_no), plate_row)
    finally:
        conn.close()


# --------------------------------------------------------------------------- #
# 检验单：补录（同板合批）/ 撤单 / 查询 / 重算
# --------------------------------------------------------------------------- #

def _api_error_like(exc: ApiError) -> ApiErrorLike:
    return ApiErrorLike(exc.status_code, exc.code, exc.message)


def process_plate_batch(
    plate_no: str, jobs: list[BatchJob], db_path: Optional[str]
) -> list[BatchOutcome]:
    """在一个 SQLite 立即事务内处理同板的一整批补录。

    * 板号不存在：整批各笔均按 404 失败（不触库写）。
    * 重号（含与库内已有单、与本批他笔重号）或矩形越界/非法：**只退回该笔**，
      兄弟笔照常插入。
    * 获准单整体只做一遍覆盖核算（原有有效单覆盖只扫一次），并按入队顺序
      得到每张获准单回执所需的渐进三块面积与有效单数。
    * 核算或写入抛错：rollback，本批获准单一张也不入库，所有本批单据一起
      收到 500 失败；库内原汇总仍可查到、保持不变。
    """

    def work(conn: sqlite3.Connection) -> list[BatchOutcome]:
        plate_row = _get_plate_row(conn, plate_no)  # 未知板 -> 整批 404
        length, width = plate_row["length_mm"], plate_row["width_mm"]

        # 1) 逐笔校验（板界/序号），非法笔只标记退回，不影响同批兄弟笔。
        candidates: list[tuple[int, int, accounting.Rectangle, str, Any]] = []
        outcomes: dict[int, BatchOutcome] = {}
        taken_seq: set[int] = set()
        for idx, job in enumerate(jobs):
            payload = job.payload
            seq = payload["seq"]
            rect = accounting.Rectangle(
                payload["x1"], payload["y1"], payload["x2"], payload["y2"]
            )
            verdict = payload["verdict"]
            note = payload.get("note")
            try:
                accounting.validate_rectangle(length, width, rect)
            except accounting.AccountingError as exc:
                outcomes[idx] = BatchOutcome(
                    rejected=_api_error_like(ValidationFailed(str(exc)))
                )
                continue
            # 板内序号唯一：库内（含已撤单）或本批他笔占用都算重号。
            existing = conn.execute(
                "SELECT 1 FROM inspections WHERE plate_no = ? AND seq = ? LIMIT 1",
                (plate_no, seq),
            ).fetchone()
            if existing is not None or seq in taken_seq:
                outcomes[idx] = BatchOutcome(
                    rejected=_api_error_like(SeqConflict(plate_no, seq))
                )
                continue
            taken_seq.add(seq)
            candidates.append((idx, seq, rect, verdict, note))

        # 2) 全部获准单先落插入（仍在同一事务内，未提交）。
        inserted: list[tuple[int, int, accounting.InspectionAreaInput]] = []
        for idx, seq, rect, verdict, note in candidates:
            try:
                cursor = conn.execute(
                    """
                    INSERT INTO inspections
                        (plate_no, seq, x1, y1, x2, y2, verdict, note, status)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'active')
                    """,
                    (plate_no, seq, rect.x1, rect.y1, rect.x2, rect.y2,
                     verdict, note),
                )
            except sqlite3.IntegrityError as exc:
                # 并发竞态兜底（正常已被前面的存在性检查拦住）：只退该笔。
                outcomes[idx] = BatchOutcome(
                    rejected=_api_error_like(SeqConflict(plate_no, seq))
                )
                continue
            inserted.append((
                idx,
                cursor.lastrowid,
                accounting.InspectionAreaInput(seq=seq, rect=rect, verdict=verdict),
            ))

        # 3) 整批一遍核算：原有有效单覆盖只扫一次 + 入队顺序渐进面积。
        #    全部笔都被退回时没有任何获准单：不重算、不触碰 plate_areas，
        #    computed_at 与原汇总保持不变（与旧接口单笔退回行为一致）。
        if not inserted:
            return [outcomes[i] for i in range(len(jobs))]

        base_orders = _active_orders_before(conn, plate_no, inserted)
        placeholders = ",".join("?" * len(inserted))
        base_active_count = conn.execute(
            f"SELECT COUNT(*) AS c FROM inspections "
            f"WHERE plate_no = ? AND status = 'active' "
            f"AND id NOT IN ({placeholders})",
            (plate_no, *(row[1] for row in inserted)),
        ).fetchone()["c"]

        new_inputs = [item[2] for item in inserted]  # 已按入队顺序
        try:
            batch_result = accounting.compute_batch_areas(
                length, width, base_orders, new_inputs, base_active_count
            )
        except accounting.AccountingError as exc:
            raise AccountingFailed(f"核算失败，整批已回滚、沿用原数据：{exc}") from exc

        # 4) 最终汇总只 upsert 一次，与本批获准单在同一事务一起生效。
        final = batch_result.final
        conn.execute(
            """
            INSERT INTO plate_areas
                (plate_no, pass_area_mm2, repaint_area_mm2, uninspected_area_mm2,
                 total_area_mm2, active_order_count, computed_at)
            VALUES (?, ?, ?, ?, ?, ?, datetime('now'))
            ON CONFLICT(plate_no) DO UPDATE SET
                pass_area_mm2       = excluded.pass_area_mm2,
                repaint_area_mm2     = excluded.repaint_area_mm2,
                uninspected_area_mm2 = excluded.uninspected_area_mm2,
                total_area_mm2       = excluded.total_area_mm2,
                active_order_count   = excluded.active_order_count,
                computed_at          = datetime('now')
            """,
            (
                plate_no,
                final.pass_area_mm2,
                final.repaint_area_mm2,
                final.uninspected_area_mm2,
                final.total_area_mm2,
                batch_result.active_order_counts[-1],
            ),
        )
        computed_at = conn.execute(
            "SELECT computed_at FROM plate_areas WHERE plate_no = ?", (plate_no,)
        ).fetchone()["computed_at"]

        # 5) 逐张获准单组装回执：按入队顺序取对应渐进前缀的面积与有效单数。
        for prefix, (idx, inspection_id, order_input) in enumerate(inserted):
            inspection_row = conn.execute(
                "SELECT * FROM inspections WHERE id = ?", (inspection_id,)
            ).fetchone()
            areas = _areas_from_breakdown(
                plate_row,
                batch_result.progress[prefix],
                batch_result.active_order_counts[prefix],
                computed_at,
            )
            outcomes[idx] = BatchOutcome(result={
                "inspection": _inspection_dict(inspection_row),
                "areas": areas,
                "changed": True,
            })

        return [outcomes[i] for i in range(len(jobs))]

    try:
        return _run_write(db_path, work)
    except ApiError as exc:
        # 整批级失败（板不存在 / 核算失败 / 写入失败）：本批一笔都不入库，
        # 所有单据收到同一个批级错误；事务已在 _run_write 内 rollback。
        like = _api_error_like(exc)
        return [BatchOutcome(batch_error=like) for _ in jobs]


def _active_orders_before(
    conn: sqlite3.Connection,
    plate_no: str,
    inserted: list[tuple[int, int, accounting.InspectionAreaInput]],
) -> list[accounting.InspectionAreaInput]:
    """读取本批插入之前的原有有效单（排除本批刚插入的行）。"""
    if not inserted:
        return _active_orders(conn, plate_no)
    placeholders = ",".join("?" * len(inserted))
    rows = conn.execute(
        f"SELECT seq, x1, y1, x2, y2, verdict FROM inspections "
        f"WHERE plate_no = ? AND status = 'active' "
        f"AND id NOT IN ({placeholders}) ORDER BY seq",
        (plate_no, *(row[1] for row in inserted)),
    ).fetchall()
    return [
        accounting.InspectionAreaInput(
            seq=row["seq"],
            rect=accounting.Rectangle(row["x1"], row["y1"], row["x2"], row["y2"]),
            verdict=row["verdict"],
        )
        for row in rows
    ]


# 进程级单例协调器：process_plate_batch 在下方已定义，回调按模块属性查找，
# 测试 monkeypatch service.process_plate_batch 时可整体替换批处理行为。
_batch_coordinator = BatchCoordinator(
    lambda plate_no, jobs, db_path: process_plate_batch(plate_no, jobs, db_path)
)


def add_inspection(
    plate_no: str,
    payload: dict[str, Any],
    db_path: Optional[str] = None,
) -> dict[str, Any]:
    """补录一张检验单：经同板合批协调器处理，成功时响应结构与旧接口一致。

    无积压则单笔成批直接处理；同板已有批在核算时，本笔进入 FIFO 队列并与
    其他等待者合成下一批。重号/越界只退回本笔（抛对应 ApiError）；整批
    核算或写入失败时本笔随整批失败，库内原汇总不变。
    """
    outcome = _batch_coordinator.submit(plate_no, payload, db_path=db_path)
    if outcome.ok:
        return outcome.result  # type: ignore[return-value]
    error = outcome.rejected or outcome.batch_error
    assert error is not None
    # 按错误码还原带正确 HTTP 状态码的领域异常（响应体格式保持不变）。
    if error.code == "validation_failed":
        raise ValidationFailed(error.message)
    if error.code == "seq_conflict":
        raise SeqConflict(plate_no, payload["seq"])
    if error.code == "plate_not_found":
        raise PlateNotFound(plate_no)
    if error.code in ("accounting_failed", "batch_failed", "write_failed"):
        raise AccountingFailed(error.message)
    raise ApiError(error.message, code=error.code)


def batch_stats(plate_no: str) -> Optional[dict[str, int]]:
    """只读返回某板的合批计数（排障/演示用）；板从未有补录时返回 None。"""
    stats = _batch_coordinator.stats(plate_no)
    if stats is None:
        return None
    return {
        "submitted": stats.submitted,
        "batches": stats.batches,
        "single_batches": stats.single_batches,
        "coalesced_batches": stats.coalesced_batches,
        "max_batch_size": stats.max_batch_size,
        "accepted": stats.accepted,
        "rejected": stats.rejected,
        "batch_failures": stats.batch_failures,
    }


def reset_batch_coordinator() -> None:
    """重置进程内合批协调器（测试隔离用；生产代码不应调用）。"""
    _batch_coordinator.reset()


def cancel_inspection(
    plate_no: str,
    seq: int,
    db_path: Optional[str] = None,
) -> dict[str, Any]:
    """撤单（软删除：status='cancelled'）并重算。重复撤单幂等返回当前状态。"""

    def work(conn: sqlite3.Connection) -> dict[str, Any]:
        plate_row = _get_plate_row(conn, plate_no)
        row = conn.execute(
            "SELECT * FROM inspections WHERE plate_no = ? AND seq = ?",
            (plate_no, seq),
        ).fetchone()
        if row is None:
            raise InspectionNotFound(plate_no, seq)

        if row["status"] == "cancelled":
            areas = _areas_dict(_get_area_row(conn, plate_no), plate_row)
            return {
                "inspection": _inspection_dict(row),
                "areas": areas,
                "changed": False,
            }

        conn.execute(
            "UPDATE inspections SET status = 'cancelled', "
            "cancelled_at = datetime('now') WHERE id = ?",
            (row["id"],),
        )
        # 撤单后重算：被撤单若曾是重叠处最大序号，较早判定自然恢复。
        areas = _recompute_and_store(conn, plate_row)
        updated = conn.execute(
            "SELECT * FROM inspections WHERE id = ?", (row["id"],)
        ).fetchone()
        return {
            "inspection": _inspection_dict(updated),
            "areas": areas,
            "changed": True,
        }

    return _run_write(db_path, work)


def recalculate(plate_no: str, db_path: Optional[str] = None) -> dict[str, Any]:
    """按当前全部有效单强制重算并落库（幂等）。"""

    def work(conn: sqlite3.Connection) -> dict[str, Any]:
        plate_row = _get_plate_row(conn, plate_no)
        return _recompute_and_store(conn, plate_row)

    return _run_write(db_path, work)


def list_inspections(
    plate_no: str,
    include_cancelled: bool = True,
    status: Optional[str] = None,
    db_path: Optional[str] = None,
) -> list[dict[str, Any]]:
    conn = connect(db_path)
    try:
        _get_plate_row(conn, plate_no)
        sql = "SELECT * FROM inspections WHERE plate_no = ?"
        params: list[Any] = [plate_no]
        if status in ("active", "cancelled"):
            sql += " AND status = ?"
            params.append(status)
        elif not include_cancelled:
            sql += " AND status = 'active'"
        sql += " ORDER BY seq ASC, id ASC"
        rows = conn.execute(sql, params).fetchall()
        return [_inspection_dict(row) for row in rows]
    finally:
        conn.close()


def get_inspection(
    plate_no: str, seq: int, db_path: Optional[str] = None
) -> dict[str, Any]:
    conn = connect(db_path)
    try:
        _get_plate_row(conn, plate_no)
        row = conn.execute(
            "SELECT * FROM inspections WHERE plate_no = ? AND seq = ?",
            (plate_no, seq),
        ).fetchone()
        if row is None:
            raise InspectionNotFound(plate_no, seq)
        return _inspection_dict(row)
    finally:
        conn.close()
