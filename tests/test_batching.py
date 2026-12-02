"""同板合批服务层测试：合流、单笔直处理、单笔退回、整批失败回滚、跨板隔离。

合批发生的时机用门控（gated）批处理回调确定性复现：第一批在门内阻塞时，
其余补录必然排队等待，开门后等待者被一次性合成下一批。
"""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from app import batching, service
from app.accounting import InspectionAreaInput, Rectangle, compute_areas

L, W = 120, 80
TOTAL = L * W


def _register(plate, db_path):
    service.register_plate(plate, L, W, db_path=db_path)


def _order(seq, x1=0, y1=0, x2=10, y2=10, verdict="pass"):
    return {"seq": seq, "x1": x1, "y1": y1, "x2": x2, "y2": y2, "verdict": verdict}


class GatedBatchProcessor:
    """替代 service.process_plate_batch：第一批开门前一直阻塞。

    ``wait_queued(n)`` 可等待协调器队列里确实积压了 n 个作业后再开门，
    消除“第一批太快完成、兄弟笔还没入队”的调度竞态。
    """

    def __init__(self, monkeypatch):
        self.gate = threading.Event()
        self.entered = threading.Event()
        self.calls: list[list[int]] = []
        self.lock = threading.Lock()
        self._real = service.process_plate_batch
        monkeypatch.setattr(service, "process_plate_batch", self)

    def wait_queued(self, plate_no: str, n: int, timeout: float = 10.0) -> None:
        """等待 n 个等待作业全部入队（首批在门内阻塞，它们不会被提前摘走）。"""
        import time

        deadline = time.time() + timeout
        while time.time() < deadline:
            state = service._batch_coordinator._states.get(plate_no)
            if state is not None:
                with state.lock:
                    queued = len(state.queue)
                if queued >= n:
                    return
            time.sleep(0.005)
        raise AssertionError(f"钢板 {plate_no} 队列未在 {timeout}s 内积压到 {n}")

    def __call__(self, plate_no, jobs, db_path):
        seqs = [j.payload["seq"] for j in jobs]
        with self.lock:
            first = not self.calls
            self.calls.append(seqs)
        if first:
            self.entered.set()
            assert self.gate.wait(timeout=15), "门控等待超时"
        return self._real(plate_no, jobs, db_path)


def _oracle(length, width, orders):
    inputs = [
        InspectionAreaInput(o["seq"], Rectangle(o["x1"], o["y1"], o["x2"], o["y2"]),
                            o["verdict"])
        for o in orders
    ]
    bd = compute_areas(length, width, inputs)
    return bd.pass_area_mm2, bd.repaint_area_mm2, bd.uninspected_area_mm2


def test_no_backlog_single_job_is_one_batch(db_path, monkeypatch):
    """无积压：单笔直处理，一批一张；响应与旧接口同构。"""
    plate = "P-BATCH-SINGLE"
    _register(plate, db_path)
    gated = GatedBatchProcessor(monkeypatch)
    gated.gate.set()  # 不阻塞

    result = service.add_inspection(plate, _order(1), db_path=db_path)
    assert result["changed"] is True
    assert result["inspection"]["seq"] == 1
    # 响应结构保持旧格式：嵌套 areas + 顶层平铺由路由层负责，service 给嵌套。
    assert result["areas"]["pass_area_mm2"] == 100
    assert result["areas"]["uninspected_area_mm2"] == TOTAL - 100
    assert gated.calls == [[1]]


def test_waiting_jobs_coalesce_into_next_batch(db_path, monkeypatch):
    """第一批核算中到达的补录全部合入下一批，一批只事务一次。"""
    plate = "P-BATCH-COALESCE"
    _register(plate, db_path)
    gated = GatedBatchProcessor(monkeypatch)

    outcomes: list[dict] = []
    errors: list[Exception] = []

    def submit(payload):
        try:
            outcomes.append(service.add_inspection(plate, payload, db_path=db_path))
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=4) as pool:
        f1 = pool.submit(submit, _order(1))
        assert gated.entered.wait(timeout=10)  # 第一批已进入并在门内阻塞
        # 此时后三笔必然排队。
        futs = [pool.submit(submit, _order(seq)) for seq in (2, 3, 4)]
        gated.wait_queued(plate, 3)  # 等待者全部入队后再开门
        gated.gate.set()
        f1.result(timeout=15)
        for f in futs:
            f.result(timeout=15)

    assert not errors, errors
    # 第一批只有 seq1；剩余 3 张被一次性合成第二批（批内按 FIFO 到达排序）。
    assert gated.calls[0] == [1]
    assert sorted(gated.calls[1]) == [2, 3, 4]
    assert len(gated.calls) == 2

    stats = service.batch_stats(plate)
    assert stats["submitted"] == 4
    assert stats["batches"] == 2
    assert stats["single_batches"] == 1
    assert stats["coalesced_batches"] == 1
    assert stats["max_batch_size"] == 3
    assert stats["accepted"] == 4
    assert stats["rejected"] == 0

    active = service.list_inspections(plate, include_cancelled=False, db_path=db_path)
    assert sorted(o["seq"] for o in active) == [1, 2, 3, 4]
    snap = service.get_plate(plate, db_path=db_path)
    got = (snap["areas"]["pass_area_mm2"], snap["areas"]["repaint_area_mm2"],
           snap["areas"]["uninspected_area_mm2"])
    assert got == _oracle(L, W, active)
    assert sum(got) == TOTAL


def test_coalesced_batch_receipts_are_progressive_in_enqueue_order(db_path, monkeypatch):
    """同批每张获准单回执：按入队顺序算到本单时的三类面积与有效单数。"""
    plate = "P-BATCH-PROGRESS"
    _register(plate, db_path)
    # 先放一张基准有效单：seq1 整板合格。
    service.add_inspection(
        plate, _order(1, 0, 0, L, W, "pass"), db_path=db_path
    )
    gated = GatedBatchProcessor(monkeypatch)

    payloads = [
        _order(5, 10, 10, 50, 50, "repaint"),   # 入队 1
        _order(2, 0, 0, 20, 20, "repaint"),     # 入队 2（低序号）
        _order(9, 30, 30, 70, 70, "pass"),      # 入队 3
    ]
    results: list[dict] = []

    def submit(payload):
        results.append(service.add_inspection(plate, payload, db_path=db_path))

    with ThreadPoolExecutor(max_workers=3) as pool:
        f0 = pool.submit(submit, payloads[0])
        assert gated.entered.wait(timeout=10)
        futs = [pool.submit(submit, p) for p in payloads[1:]]
        gated.wait_queued(plate, 2)
        gated.gate.set()
        f0.result(timeout=15)
        for f in futs:
            f.result(timeout=15)

    # seq5 是单笔批；seq2/seq9 合成一批（批内 FIFO 顺序以实际调用为准）。
    assert gated.calls[0] == [5]
    second_batch_seqs = gated.calls[1]
    assert sorted(second_batch_seqs) == [2, 9]
    by_seq = {r["inspection"]["seq"]: r for r in results}
    payload_by_seq = {p["seq"]: p for p in payloads}

    # 逐张回执与“基准 + 截至该入队位置的新单”预言机比对。
    base = [{"seq": 1, "x1": 0, "y1": 0, "x2": L, "y2": W, "verdict": "pass"}]
    cumulative = list(base)
    # seq5 先单独成批，随后按第二批的实际入队顺序逐张核验。
    enqueue_order = [5, *second_batch_seqs]
    for expected_count, seq in zip([2, 3, 4], enqueue_order):
        payload = payload_by_seq[seq]
        cumulative.append(payload)
        receipt = by_seq[seq]
        assert receipt["areas"]["active_order_count"] == expected_count
        assert (
            receipt["areas"]["pass_area_mm2"],
            receipt["areas"]["repaint_area_mm2"],
            receipt["areas"]["uninspected_area_mm2"],
        ) == _oracle(L, W, cumulative)

    # 最终汇总与最后一张回执一致，且可经 GET areas 查到。
    final_areas = service.get_areas(plate, db_path=db_path)
    assert (final_areas["pass_area_mm2"], final_areas["repaint_area_mm2"],
            final_areas["uninspected_area_mm2"]) == _oracle(L, W, cumulative)
    assert final_areas["active_order_count"] == 4
    assert by_seq[9]["areas"]["computed_at"] == final_areas["computed_at"]


def test_duplicate_seq_only_rejects_that_job(db_path, monkeypatch):
    """重号只退回该笔（409），同批兄弟笔照常入库。"""
    from app.errors import SeqConflict

    plate = "P-BATCH-DUP"
    _register(plate, db_path)
    service.add_inspection(plate, _order(3), db_path=db_path)
    gated = GatedBatchProcessor(monkeypatch)

    errors: list[Exception] = []
    ok_seqs: list[int] = []

    def submit(payload):
        try:
            r = service.add_inspection(plate, payload, db_path=db_path)
            ok_seqs.append(r["inspection"]["seq"])
        except SeqConflict as exc:
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=3) as pool:
        f0 = pool.submit(submit, _order(4))
        assert gated.entered.wait(timeout=10)
        # 同批两笔：seq5 正常；seq3 与库内重号 -> 只退该笔。
        f_dup = pool.submit(submit, _order(3))
        f_ok = pool.submit(submit, _order(5))
        gated.wait_queued(plate, 2)
        gated.gate.set()
        f0.result(timeout=15)
        f_dup.result(timeout=15)
        f_ok.result(timeout=15)

    assert len(errors) == 1 and errors[0].code == "seq_conflict"
    assert sorted(ok_seqs) == [4, 5]
    active = service.list_inspections(plate, include_cancelled=False, db_path=db_path)
    assert sorted(o["seq"] for o in active) == [3, 4, 5]

    stats = service.batch_stats(plate)
    assert stats["accepted"] == 3   # 预置 seq3 + seq4 + seq5
    assert stats["rejected"] == 1
    assert stats["batch_failures"] == 0


def test_out_of_bounds_only_rejects_that_job(db_path, monkeypatch):
    """越界只退回该笔（422），同批获准单与最终汇总照常生效。"""
    from app.errors import ValidationFailed

    plate = "P-BATCH-OOB"
    _register(plate, db_path)
    gated = GatedBatchProcessor(monkeypatch)
    errors: list[Exception] = []

    def submit(payload):
        try:
            return service.add_inspection(plate, payload, db_path=db_path)
        except ValidationFailed as exc:
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=3) as pool:
        f0 = pool.submit(submit, _order(1))
        assert gated.entered.wait(timeout=10)
        bad = pool.submit(submit, _order(2, x2=L + 1))
        good = pool.submit(submit, _order(3))
        gated.wait_queued(plate, 2)
        gated.gate.set()
        f0.result(timeout=15)
        bad.result(timeout=15)
        good.result(timeout=15)

    assert len(errors) == 1 and errors[0].code == "validation_failed"
    active = service.list_inspections(plate, include_cancelled=False, db_path=db_path)
    assert sorted(o["seq"] for o in active) == [1, 3]
    areas = service.get_areas(plate, db_path=db_path)
    assert areas["active_order_count"] == 2


def test_in_batch_duplicate_seq_between_two_new_jobs(db_path, monkeypatch):
    """同批内部两笔互相重号：后到那笔退回，先到的入库。"""
    from app.errors import SeqConflict

    plate = "P-BATCH-INNER-DUP"
    _register(plate, db_path)
    gated = GatedBatchProcessor(monkeypatch)
    errors: list[Exception] = []

    def submit(payload):
        try:
            return service.add_inspection(plate, payload, db_path=db_path)
        except SeqConflict as exc:
            errors.append(exc)

    # 3 个工作线程：seq1 占住门内首批，两个 seq7 并发入队；
    # 等待由主线程完成，不能占用池线程，否则第二个作业可能永远得不到调度。
    with ThreadPoolExecutor(max_workers=3) as pool:
        f0 = pool.submit(submit, _order(1))
        assert gated.entered.wait(timeout=10)
        f_a = pool.submit(submit, _order(7))
        f_b = pool.submit(submit, _order(7))
        gated.wait_queued(plate, 2)
        gated.gate.set()
        f0.result(timeout=15)
        f_a.result(timeout=15)
        f_b.result(timeout=15)

    assert len(errors) == 1
    active = service.list_inspections(plate, include_cancelled=False, db_path=db_path)
    assert sorted(o["seq"] for o in active) == [1, 7]


def test_whole_batch_failure_persists_nothing(db_path, monkeypatch):
    """核算失败：整批获准单一张不入库，原汇总不变，各笔都收 500。"""
    from unittest.mock import patch

    from app.accounting import AccountingError
    from app.errors import AccountingFailed

    plate = "P-BATCH-FAIL"
    _register(plate, db_path)
    service.add_inspection(
        plate, _order(1, 0, 0, L, W, "pass"), db_path=db_path
    )
    before = service.get_areas(plate, db_path=db_path)

    gated = GatedBatchProcessor(monkeypatch)

    def boom(*args, **kwargs):
        raise AccountingError("注入的整批核算故障")

    failures: list[Exception] = []

    def submit(payload):
        try:
            service.add_inspection(plate, payload, db_path=db_path)
        except AccountingFailed as exc:
            failures.append(exc)

    # 门控让两笔各自成批且都在 compute_batch_areas 被注入故障的情况下
    # 处理 -> 每个事务都整体回滚，两笔均不入库、原汇总不变。
    with patch("app.accounting.compute_batch_areas", side_effect=boom):
        t1 = threading.Thread(target=submit, args=(_order(41),))
        t1.start()
        assert gated.entered.wait(timeout=10)
        t2 = threading.Thread(target=submit, args=(_order(42),))
        t2.start()
        gated.wait_queued(plate, 1)  # seq42 已进入队列再开门
        gated.gate.set()
        t1.join(timeout=15)
        t2.join(timeout=15)

    assert len(failures) == 2
    assert all(f.code == "accounting_failed" for f in failures)
    active = service.list_inspections(plate, include_cancelled=False, db_path=db_path)
    assert [o["seq"] for o in active] == [1]
    after = service.get_areas(plate, db_path=db_path)
    assert after == before
    assert service.batch_stats(plate)["batch_failures"] >= 1


def test_unknown_plate_rejects_whole_batch_404(db_path, monkeypatch):
    from app.errors import PlateNotFound

    with pytest.raises(PlateNotFound):
        service.add_inspection(
            "NO-SUCH", _order(1), db_path=db_path
        )


def test_coalesced_multi_job_batch_is_atomic_on_failure(db_path, monkeypatch):
    """多张获准单合在同一批，核算失败时整批原子回滚：一张也不入库。"""
    from unittest.mock import patch

    from app.accounting import AccountingError
    from app.errors import AccountingFailed

    plate = "P-BATCH-COALESCE-FAIL"
    _register(plate, db_path)
    service.add_inspection(
        plate, _order(1, 0, 0, L, W, "pass"), db_path=db_path
    )
    before = service.get_areas(plate, db_path=db_path)
    gated = GatedBatchProcessor(monkeypatch)

    def boom(*args, **kwargs):
        raise AccountingError("合批核算注入故障")

    failures: list[Exception] = []

    def submit(payload):
        try:
            service.add_inspection(plate, payload, db_path=db_path)
        except AccountingFailed as exc:
            failures.append(exc)

    # patch 覆盖整个批处理窗口；门控保证 seq2 首批、seq3/4 合成第二批。
    with patch("app.accounting.compute_batch_areas", side_effect=boom):
        with ThreadPoolExecutor(max_workers=3) as pool:
            f0 = pool.submit(submit, _order(2))
            assert gated.entered.wait(timeout=10)
            f_a = pool.submit(submit, _order(3))
            f_b = pool.submit(submit, _order(4))
            gated.wait_queued(plate, 2)
            gated.gate.set()
            f0.result(timeout=15)
            f_a.result(timeout=15)
            f_b.result(timeout=15)

    # 三笔（一批单笔 + 一批两笔合批）全部失败，无任何新单残留。
    assert len(failures) == 3
    active = service.list_inspections(plate, include_cancelled=False, db_path=db_path)
    assert [o["seq"] for o in active] == [1]
    assert service.get_areas(plate, db_path=db_path) == before
    stats = service.batch_stats(plate)
    assert stats["accepted"] == 1          # 只有预置的 seq1
    # batch_failures 按笔计数：单笔批 1 笔 + 合批 2 笔 = 3 笔随批失败。
    assert stats["batch_failures"] == 3
    assert stats["coalesced_batches"] == 1


def test_different_plates_have_independent_queues(db_path, monkeypatch):
    """跨板互不排队：A 板门控阻塞时 B 板补录立即处理。"""
    pa, pb = "P-A", "P-B"
    _register(pa, db_path)
    _register(pb, db_path)

    real = service.process_plate_batch
    gate_a = threading.Event()
    entered_a = threading.Event()
    lock = threading.Lock()
    calls: list[tuple[str, list[int]]] = []

    def selective(plate_no, jobs, path):
        seqs = [j.payload["seq"] for j in jobs]
        with lock:
            calls.append((plate_no, seqs))
        if plate_no == pa and not gate_a.is_set():
            entered_a.set()
            assert gate_a.wait(timeout=15)
        return real(plate_no, jobs, path)

    monkeypatch.setattr(service, "process_plate_batch", selective)

    def submit_a():
        service.add_inspection(pa, _order(1), db_path=db_path)

    t = threading.Thread(target=submit_a)
    t.start()
    assert entered_a.wait(timeout=10)

    # A 板堵在门内，B 板必须不受影响地完成。
    r_b = service.add_inspection(pb, _order(1), db_path=db_path)
    assert r_b["inspection"]["plate_no"] == pb
    gate_a.set()
    t.join(timeout=15)

    assert ("P-B", [1]) in calls
    assert ("P-A", [1]) in calls


def test_coordinator_direct_unit_semantics():
    """协调器本体：无积压单笔批、有积压合批、逐笔结局独立。"""
    coord = batching.BatchCoordinator(lambda p, jobs, path: [
        batching.BatchOutcome(result={"seq": j.payload["seq"]}) for j in jobs
    ])
    out = coord.submit("X", {"seq": 1})
    assert out.ok and out.result == {"seq": 1}
    stats = coord.stats("X")
    assert stats.batches == 1 and stats.single_batches == 1
    assert coord.stats("NEVER") is None


def test_coordinator_guards_short_outcome_list_no_hang():
    """回调对多作业批返回数量不足时补齐批级失败，每个作业都被结算、不悬挂。

    用一个在“第一批已进入、队列里另有 2 个等待者”时才放行的门，确定性地
    构造出多作业第二批，避免依赖线程调度时序。
    """
    import time

    def short(p, jobs, path):
        # 无论批里多少作业，故意只返回 1 个结局（取批内第一个作业的 seq）。
        return [batching.BatchOutcome(result={"seq": jobs[0].payload["seq"]})]

    coord = batching.BatchCoordinator(short)
    release = threading.Event()
    real = coord._process_batch

    def gated(p, jobs, path):
        # 第一批（必然是单笔 [1]）阻塞到第二批的两个作业都已排队。
        if len(jobs) == 1:
            state = coord._states[p]
            deadline = time.time() + 10
            while time.time() < deadline:
                with state.lock:
                    if state.stats.submitted == 3 and len(state.queue) == 2:
                        break
                time.sleep(0.005)
            release.wait(10)
        return real(p, jobs, path)

    coord._process_batch = gated
    results: list[batching.BatchOutcome] = []

    def submit(seq):
        results.append(coord.submit("Y", {"seq": seq}))

    t1 = threading.Thread(target=submit, args=(1,))
    t1.start()
    # 让 t1 确定成为首批并进入门内等待，再起两个作业。
    time.sleep(0.1)
    t2 = threading.Thread(target=submit, args=(2,))
    t3 = threading.Thread(target=submit, args=(3,))
    t2.start()
    t3.start()
    # 两个等待者都入队后，门内条件满足，放行第一批。
    release.set()
    t1.join(10)
    t2.join(10)
    t3.join(10)

    assert len(results) == 3
    # 首批 [1]：1 作业 1 结局，正常；第二批 [2,3]：2 作业只回 1 结局，
    # 另一个被防御性补齐为 batch_failed。三个作业都被结算、无悬挂。
    assert sum(1 for r in results if r.ok) == 2
    failed = [r for r in results if r.batch_error is not None]
    assert len(failed) == 1 and failed[0].batch_error.code == "batch_failed"
