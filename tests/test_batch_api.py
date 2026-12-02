"""HTTP 层同板合批测试：经真实 FastAPI 路由 + SQLite，覆盖响应格式与状态码。"""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

from app import accounting, service

PLATE = "P-HTTP-BATCH"
L, W = 120, 60
TOTAL = L * W


def _register(client, plate=PLATE, length=L, width=W):
    return client.post("/plates", json={
        "plate_no": plate, "length_mm": length, "width_mm": width,
    })


def _payload(seq, x1=0, y1=0, x2=10, y2=10, verdict="pass"):
    return {"seq": seq, "x1": x1, "y1": y1, "x2": x2, "y2": y2, "verdict": verdict}


class _Gate:
    def __init__(self, monkeypatch):
        self.event = threading.Event()
        self.entered = threading.Event()
        self.real = service.process_plate_batch
        self.calls: list[list[int]] = []
        self.lock = threading.Lock()

        def gated(plate_no, jobs, db_path):
            seqs = [j.payload["seq"] for j in jobs]
            with self.lock:
                first = not self.calls
                self.calls.append(seqs)
            if first:
                self.entered.set()
                assert self.event.wait(timeout=15)
            return self.real(plate_no, jobs, db_path)

        monkeypatch.setattr(service, "process_plate_batch", gated)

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


def test_http_batch_stats_endpoint(client):
    _register(client)
    r = client.get(f"/plates/{PLATE}/batch-stats")
    assert r.status_code == 200
    body = r.json()
    assert body["plate_no"] == PLATE
    for key in ("submitted", "batches", "single_batches", "coalesced_batches",
                "max_batch_size", "accepted", "rejected", "batch_failures"):
        assert body[key] == 0
    # /api 前缀别名同样挂载。
    assert client.get(f"/api/plates/{PLATE}/batch-stats").status_code == 200


def test_http_coalesced_batch_keeps_original_response_shape(client, monkeypatch):
    _register(client)
    gate = _Gate(monkeypatch)
    responses: list[dict] = []
    statuses: list[int] = []
    resp_lock = threading.Lock()

    def post(payload):
        r = client.post(f"/plates/{PLATE}/inspections", json=payload)
        with resp_lock:
            statuses.append(r.status_code)
            if r.status_code == 201:
                responses.append(r.json())

    with ThreadPoolExecutor(max_workers=4) as pool:
        f1 = pool.submit(post, _payload(1, 0, 0, L, W, "pass"))
        assert gate.entered.wait(timeout=10)
        futs = [
            pool.submit(post, _payload(2, 10, 10, 40, 40, "repaint")),
            pool.submit(post, _payload(3, 0, 0, 20, 20, "pass")),
        ]
        gate.wait_queued(PLATE, 2)
        gate.event.set()
        f1.result(timeout=15)
        for f in futs:
            f.result(timeout=15)

    # 第二批的内部顺序按 FIFO 到达，可能与线程提交顺序不同；按集合断言。
    assert gate.calls[0] == [1]
    assert sorted(gate.calls[1]) == [2, 3]
    assert len(gate.calls) == 2
    assert sorted(statuses) == [201, 201, 201]
    assert len(responses) == 3

    for body in responses:
        # 旧响应格式：inspection / areas / changed，且面积字段平铺到顶层。
        assert body["changed"] is True
        assert set(("seq", "status", "verdict")).issubset(body["inspection"])
        areas = body["areas"]
        for key in ("pass_area_mm2", "repaint_area_mm2",
                    "uninspected_area_mm2", "active_order_count", "computed_at"):
            assert key in areas
        assert body["repaint_area_mm2"] == areas["repaint_area_mm2"]
        # 兼容别名保持可用。
        assert body["qualified_area_mm2"] == body["pass_area_mm2"]
        assert body["untested_area_mm2"] == body["uninspected_area_mm2"]
        assert areas["pass_area_mm2"] + areas["repaint_area_mm2"] \
            + areas["uninspected_area_mm2"] == TOTAL

    by_seq = {b["inspection"]["seq"]: b for b in responses}
    # 首批 seq1 单独成批；第二张批内按实际 FIFO 入队位置给出渐进有效单数。
    assert by_seq[1]["areas"]["active_order_count"] == 1
    second_batch_counts = sorted(
        by_seq[seq]["areas"]["active_order_count"] for seq in gate.calls[1]
    )
    assert second_batch_counts == [2, 3]

    # 最终汇总与批内最后一张获准单回执一致，GET areas 可查。
    final = client.get(f"/plates/{PLATE}/areas").json()
    last_seq = gate.calls[1][-1]
    last = by_seq[last_seq]["areas"]
    assert (final["pass_area_mm2"], final["repaint_area_mm2"],
            final["uninspected_area_mm2"]) == (
        last["pass_area_mm2"], last["repaint_area_mm2"],
        last["uninspected_area_mm2"],
    )
    stats = client.get(f"/plates/{PLATE}/batch-stats").json()
    assert stats["coalesced_batches"] == 1 and stats["max_batch_size"] == 2


def test_http_rejections_are_per_job_and_siblings_commit(client, monkeypatch):
    _register(client)
    gate = _Gate(monkeypatch)
    results: list[tuple[int, dict]] = []
    lock = threading.Lock()

    def post(payload):
        r = client.post(f"/plates/{PLATE}/inspections", json=payload)
        with lock:
            results.append((r.status_code, r.json()))

    with ThreadPoolExecutor(max_workers=4) as pool:
        f1 = pool.submit(post, _payload(1))
        assert gate.entered.wait(timeout=10)
        f_dup = pool.submit(post, _payload(1))            # 重号 -> 409
        f_oob = pool.submit(post, _payload(2, x2=L + 1))  # 越界 -> 422
        f_ok = pool.submit(post, _payload(3))             # 正常 -> 201
        gate.wait_queued(PLATE, 3)
        gate.event.set()
        for f in (f1, f_dup, f_oob, f_ok):
            f.result(timeout=15)

    codes = sorted(code for code, _ in results)
    assert codes == [201, 201, 409, 422]
    by_code: dict[int, dict] = {}
    for code, body in results:
        by_code.setdefault(code, body)
    assert by_code[409]["error"]["code"] == "seq_conflict"
    assert by_code[422]["error"]["code"] == "validation_failed"

    active = client.get(f"/plates/{PLATE}/inspections?status=active").json()
    assert sorted(o["seq"] for o in active) == [1, 3]
    stats = client.get(f"/plates/{PLATE}/batch-stats").json()
    assert stats["accepted"] == 2 and stats["rejected"] == 2


def test_http_accounting_failure_rolls_back_whole_batch(client, monkeypatch):
    from unittest.mock import patch

    _register(client)
    gate = _Gate(monkeypatch)

    def boom(*args, **kwargs):
        raise accounting.AccountingError("HTTP 注入核算故障")

    codes: list[int] = []
    lock = threading.Lock()

    def post(payload):
        # 每个请求线程各自进入 patch 上下文；patch 在请求处理期间始终生效，
        # 线程退出后才恢复，不会影响其他用例（外层用例结束时也已恢复）。
        with patch("app.accounting.compute_batch_areas", side_effect=boom):
            r = client.post(f"/plates/{PLATE}/inspections", json=payload)
        with lock:
            codes.append(r.status_code)

    with patch("app.accounting.compute_batch_areas", side_effect=boom):
        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(post, _payload(1))
            assert gate.entered.wait(timeout=10)
            f2 = pool.submit(post, _payload(2))
            gate.wait_queued(PLATE, 1)
            gate.event.set()
            f1.result(timeout=15)
            f2.result(timeout=15)

    assert sorted(codes) == [500, 500]
    # 整批回滚：无单据入库，面积仍是登记时的全未检。
    assert client.get(f"/plates/{PLATE}/inspections").json() == []
    areas = client.get(f"/plates/{PLATE}/areas").json()
    assert areas["uninspected_area_mm2"] == TOTAL
    assert areas["pass_area_mm2"] == 0 and areas["repaint_area_mm2"] == 0


def test_http_concurrent_burst_without_gate_still_correct(client):
    """不做门控的并发突发：最终状态与预言机一致（合批与否结果都必须正确）。"""
    _register(client, plate="P-BURST")
    import random

    rnd = random.Random(20261202)
    n = 16
    payloads = []
    for seq in range(1, n + 1):
        x1 = rnd.randint(0, L - 6)
        y1 = rnd.randint(0, W - 6)
        payloads.append(_payload(
            seq, x1, y1,
            min(L, x1 + rnd.randint(1, 30)),
            min(W, y1 + rnd.randint(1, 30)),
            rnd.choice(["pass", "repaint"]),
        ))

    errors = []
    with ThreadPoolExecutor(max_workers=8) as pool:
        def post(payload):
            r = client.post("/plates/P-BURST/inspections", json=payload)
            if r.status_code != 201:
                errors.append((payload["seq"], r.status_code, r.text))
        list(pool.map(post, payloads))

    assert not errors
    active = client.get("/plates/P-BURST/inspections?status=active").json()
    assert len(active) == n
    areas = client.get("/plates/P-BURST/areas").json()
    got = (areas["pass_area_mm2"], areas["repaint_area_mm2"],
           areas["uninspected_area_mm2"])

    from app.accounting import InspectionAreaInput, Rectangle, compute_areas
    inputs = [
        InspectionAreaInput(o["seq"], Rectangle(o["x1"], o["y1"], o["x2"], o["y2"]),
                            o["verdict"])
        for o in active
    ]
    bd = compute_areas(L, W, inputs)
    assert got == (bd.pass_area_mm2, bd.repaint_area_mm2, bd.uninspected_area_mm2)
    assert sum(got) == TOTAL
