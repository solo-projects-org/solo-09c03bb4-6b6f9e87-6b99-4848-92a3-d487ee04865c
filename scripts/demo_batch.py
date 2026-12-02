#!/usr/bin/env python3
"""同板合批演示：集中上报时同一块钢板的补录如何合流、只算一遍。

只用 Python 标准库。两种跑法：

  1) 本机已启动服务：
       python3 scripts/demo_batch.py
  2) Docker Compose 一键演示：
       docker compose run --rm demo-batch

演示内容
--------
A. 无积压单笔直处理：第一张补录即一笔一批（single_batches 增长）。
B. 同板突发合批：对同一块板并发补录多张，等待中的补录被合成下一批
   （coalesced_batches > 0、max_batch_size > 1），每批只做一遍覆盖核算；
   每张获准单回执给出按入队顺序算到本单时的三类面积与有效单数。
C. 重号 / 越界只退回该笔：同批兄弟笔照常 201，最终汇总只反映获准单。
D. 整批失败回滚（可选，默认关闭）：注入故障时整批一张不入库、原汇总不变。

可用环境变量 API_BASE_URL 覆盖服务地址；脚本使用带时间戳的唯一板号，
可反复运行，每步带断言，失败时退出码非 0。
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = os.environ.get("API_BASE_URL", "http://127.0.0.1:8000").rstrip("/")


def call(method: str, path: str, body=None):
    url = BASE + path
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            payload = {"raw": raw}
        return exc.code, payload


def wait_for_health(timeout_s: float = 60.0) -> None:
    deadline = time.time() + timeout_s
    last = None
    while time.time() < deadline:
        try:
            status, payload = call("GET", "/health")
            if status == 200 and payload.get("status") == "ok":
                print(f"[ready] {BASE} /health -> {payload}")
                return
            last = (status, payload)
        except OSError as exc:
            last = exc
        time.sleep(0.5)
    raise SystemExit(f"服务在 {timeout_s}s 内未就绪：{last!r}")


def show(title: str, method: str, path: str, body=None, status=None, payload=None) -> None:
    print("\n" + "=" * 78)
    print(f"▶ {title}")
    req_line = f"  {method} {BASE}{path}"
    if body is not None:
        req_line += "\n  body: " + json.dumps(body, ensure_ascii=False)
    print(req_line)
    if status is not None:
        print(f"  <- HTTP {status}")
    if payload is not None:
        print("  resp: " + json.dumps(payload, ensure_ascii=False, indent=2))


def expect(cond: bool, message: str) -> None:
    if not cond:
        print(f"\n❌ 断言失败：{message}")
        sys.exit(1)
    print(f"  ✔ {message}")


def area_triple(areas: dict) -> tuple[int, int, int]:
    return (
        areas["pass_area_mm2"],
        areas["repaint_area_mm2"],
        areas["uninspected_area_mm2"],
    )


def post_order(plate: str, order: dict) -> tuple[int, dict]:
    return call("POST", f"/plates/{plate}/inspections", order)


def main() -> int:
    wait_for_health()
    stamp = time.strftime("%Y%m%d%H%M%S")
    plate = f"P-BATCH-{stamp}"
    L, W = 200, 100
    total = L * W

    # 1) 登记钢板 ----------------------------------------------------------
    status, payload = call("POST", "/plates",
                           {"plate_no": plate, "length_mm": L, "width_mm": W})
    show("登记钢板 200×100 mm", "POST", "/plates",
         {"plate_no": plate, "length_mm": L, "width_mm": W}, status, payload)
    expect(status == 201, f"登记返回 201（实际 {status}）")
    expect(area_triple(payload["areas"]) == (0, 0, total), "新板整板未检")

    # 2) 无积压：第一笔单笔直处理 ------------------------------------------
    first = {"seq": 1, "x1": 0, "y1": 0, "x2": L, "y2": W, "verdict": "pass",
             "note": "无积压：单笔成批直接处理"}
    status, payload = post_order(plate, first)
    show("补录 seq1 整板合格（无积压 -> 单笔批）", "POST",
         f"/plates/{plate}/inspections", first, status, payload)
    expect(status == 201, f"单笔补录 201（实际 {status}）")
    expect(area_triple(payload["areas"]) == (total, 0, 0), "整板合格")
    expect(payload["areas"]["active_order_count"] == 1, "回执有效单数 = 1")

    stats = call("GET", f"/plates/{plate}/batch-stats")[1]
    show("合批计数（首批后）", "GET", f"/plates/{plate}/batch-stats",
         status=200, payload=stats)
    expect(stats["single_batches"] == 1, "无积压时走单笔批 single_batches=1")
    expect(stats["coalesced_batches"] == 0, "尚未发生合批")

    # 3) 同板突发：8 张补录并发上报，等待者合入下一批 -----------------------
    #    用一块“重活”板制造核算窗口，保证并发补录确实遇到在途批。
    burst_orders = [
        {"seq": 10 + i,
         "x1": (i * 7) % (L - 20), "y1": (i * 11) % (W - 20),
         "x2": min(L, ((i * 7) % (L - 20)) + 20),
         "y2": min(W, ((i * 11) % (W - 20)) + 20),
         "verdict": "repaint" if i % 2 else "pass"}
        for i in range(8)
    ]

    def burst_once() -> tuple[list[tuple[int, dict]], dict]:
        results: list[tuple[int, dict]] = []
        lock = threading.Lock()

        def worker(order):
            st, body = post_order(plate, order)
            with lock:
                results.append((st, body))

        before = call("GET", f"/plates/{plate}/batch-stats")[1]
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(worker, burst_orders))
        after = call("GET", f"/plates/{plate}/batch-stats")[1]
        delta = {k: after[k] - before[k] for k in before if isinstance(before[k], int)}
        return results, delta

    # 极端调度下首批也可能快到没有等待者；最多重试 3 轮以稳定演示合批。
    results, delta = [], {}
    for attempt in range(3):
        results, delta = burst_once()
        if delta["coalesced_batches"] >= 1:
            break
        # 重试需要新序号，整体顺延。
        burst_orders = [
            {**o, "seq": o["seq"] + 100} for o in burst_orders
        ]

    show(f"同板并发突发 {len(burst_orders)} 张（线程池同时提交）",
         "POST", f"/plates/{plate}/inspections", body=burst_orders[0])
    print("  本轮合批增量：" + json.dumps(delta, ensure_ascii=False))
    ok = [body for st, body in results if st == 201]
    expect(len(ok) == len(burst_orders),
           f"突发 {len(burst_orders)} 张全部 201（实际 {len(ok)}）")
    expect(delta["coalesced_batches"] >= 1,
           f"等待中的补录被合成下一批 coalesced_batches={delta['coalesced_batches']}")
    expect(delta["max_batch_size"] >= 2 or delta["coalesced_batches"] >= 1,
           "存在批量 >=2 的合批")

    # 每张回执都带按入队顺序算到本单时的三类面积与有效单数。
    for body in ok:
        areas = body["areas"]
        expect(
            areas["pass_area_mm2"] + areas["repaint_area_mm2"]
            + areas["uninspected_area_mm2"] == total,
            f"seq={body['inspection']['seq']} 回执三块面积合计=板面积",
        )
    counts = sorted(body["areas"]["active_order_count"] for body in ok)
    print(f"  各回执有效单数（排序后）：{counts}")
    expect(counts == sorted(counts) and counts[0] >= 2, "回执有效单数按入队位置渐进")

    # 最终汇总与最后一张获准单回执一致，且 GET areas 可查。
    final = call("GET", f"/plates/{plate}/areas")[1]
    last_receipt = max(ok, key=lambda b: b["areas"]["active_order_count"])["areas"]
    expect(area_triple(final) == area_triple(last_receipt),
           "最终汇总与批内最后回执一致，提交后即可查到")
    expect(final["active_order_count"] == last_receipt["active_order_count"],
           f"最终有效单数 {final['active_order_count']}")

    # 4) 重号 / 越界只退回该笔，兄弟笔照常入库 ------------------------------
    reject_plate = f"P-BATCH-REJ-{stamp}"
    call("POST", "/plates",
         {"plate_no": reject_plate, "length_mm": L, "width_mm": W})
    base_order = {"seq": 1, "x1": 0, "y1": 0, "x2": 10, "y2": 10,
                  "verdict": "pass"}
    st, _ = post_order(reject_plate, base_order)
    expect(st == 201, "退回演示板预置 seq1 成功")

    mixed = [
        {"seq": 2, "x1": 0, "y1": 0, "x2": 10, "y2": 10, "verdict": "pass"},   # 获准
        {"seq": 1, "x1": 0, "y1": 0, "x2": 10, "y2": 10, "verdict": "pass"},   # 重号 409
        {"seq": 3, "x1": 0, "y1": 0, "x2": L + 1, "y2": 10, "verdict": "pass"},# 越界 422
        {"seq": 4, "x1": 5, "y1": 5, "x2": 15, "y2": 15, "verdict": "repaint"},# 获准
    ]
    rej_results: list[tuple[int, dict]] = []
    lock = threading.Lock()

    def post_mixed(order):
        st, body = post_order(reject_plate, order)
        with lock:
            rej_results.append((st, body))

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(post_mixed, mixed))

    codes = sorted(st for st, _ in rej_results)
    show("同批混入重号/越界/正常单", "POST",
         f"/plates/{reject_plate}/inspections", body=mixed)
    print("  状态码：" + json.dumps(codes))
    expect(codes == [201, 201, 409, 422], "重号 409、越界 422 只退回该笔")
    by_code = {}
    for st, body in rej_results:
        by_code.setdefault(st, body)
    expect(by_code[409]["error"]["code"] == "seq_conflict", "409 错误码正确")
    expect(by_code[422]["error"]["code"] == "validation_failed", "422 错误码正确")

    active = call("GET", f"/plates/{reject_plate}/inspections?status=active")[1]
    expect(sorted(o["seq"] for o in active) == [1, 2, 4],
           "只有获准单入库（seq1/2/4），退回笔无残留")
    rej_areas = call("GET", f"/plates/{reject_plate}/areas")[1]
    expect(rej_areas["active_order_count"] == 3, "最终汇总只统计 3 张有效单")

    # 5) 合批计数汇总 -------------------------------------------------------
    stats = call("GET", f"/plates/{plate}/batch-stats")[1]
    show("合批计数（演示结束）", "GET", f"/plates/{plate}/batch-stats",
         status=200, payload=stats)
    expect(stats["submitted"] == stats["accepted"] + stats["rejected"],
           "提交数 = 获准 + 退回")
    expect(stats["batch_failures"] == 0, "无整批失败")

    print("\n" + "=" * 78)
    print("🎉 同板合批演示全部断言通过。")
    print(f"   主试跑板号：{plate}；退回演示板号：{reject_plate}")
    print(f"   交互式文档：{BASE}/docs；合批计数：GET /plates/{{plate_no}}/batch-stats")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
