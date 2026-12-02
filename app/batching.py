"""同板补录合批协调器（进程内、按板号隔离）。

背景
----
分区检验单集中上报时，同一块钢板的补录会在短时间内密集到达。原 API 每来
一张补录就开一个 ``BEGIN IMMEDIATE`` 事务、把该板全部有效单的覆盖重算
一遍，同一块板被反复核算。本协调器把**同一块板**上等待中的补录合成一批：

* 没有积压时（当前没有该板的批在核算），新补录直接组成单笔批处理，行为与
  旧接口一致——请求路径上没有额外等待窗口。
* 已有一批正在核算时，后到的补录进入该板的 FIFO 队列；当前批一结束，队列
  里的等待者一次性合成下一批，一批只做一次事务、一遍覆盖核算。
* 不同板号各有独立队列与工作线程，互不排队、互不阻塞。

调用契约
--------
``submit`` 阻塞到该补录所在批次落库（或被退回）后返回
:class:`BatchOutcome`。批内个别单据的重号 / 越界只退回该笔（``rejected``
携带该笔自己的错误），同批兄弟单据照常获准；核算或写入失败则整批回滚，
本批所有单据一起在 ``batch_error`` 上失败、一张也不入库。

协调器只负责排队与线程编排，所有数据库读写仍在 :mod:`app.service` 的
SQLite 立即事务内完成；进程重启后队列清空，SQLite 仍是唯一持久事实来源。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any, Callable, Optional


@dataclass(slots=True)
class BatchJob:
    """一次补录请求在合批队列里的载体。"""

    plate_no: str
    payload: dict[str, Any]
    db_path: Optional[str]
    _event: threading.Event = field(default_factory=threading.Event)
    outcome: Optional["BatchOutcome"] = None

    def complete(self, outcome: "BatchOutcome") -> None:
        self.outcome = outcome
        self._event.set()

    def wait(self, timeout: Optional[float] = None) -> bool:
        return self._event.wait(timeout)


@dataclass(frozen=True, slots=True)
class BatchOutcome:
    """单笔补录的最终结局（三选一）。"""

    result: Optional[dict[str, Any]] = None
    rejected: Optional[ApiErrorLike] = None
    batch_error: Optional[ApiErrorLike] = None

    @property
    def ok(self) -> bool:
        return self.result is not None


@dataclass(frozen=True, slots=True)
class ApiErrorLike:
    """协调器不依赖 web 层，错误以轻量值对象透传，由 service 层还原。"""

    status_code: int
    code: str
    message: str


@dataclass(slots=True)
class PlateStats:
    """单板块的合批可观测计数（仅用于只读排障端点，不参与业务判定）。"""

    submitted: int = 0
    batches: int = 0
    single_batches: int = 0
    coalesced_batches: int = 0
    max_batch_size: int = 0
    accepted: int = 0
    rejected: int = 0
    batch_failures: int = 0


class _PlateState:
    """单板的 FIFO 队列 + 串行工作线程 + 计数。"""

    def __init__(self, plate_no: str) -> None:
        self.plate_no = plate_no
        self.queue: list[BatchJob] = []
        self.lock = threading.Lock()
        self.has_worker = False
        self.processing = False  # 是否已有一批被摘下、正在核算
        self.stats = PlateStats()


class BatchCoordinator:
    """按板号串行化、按批合流的补录协调器。"""

    def __init__(
        self,
        process_batch: Callable[[str, list[BatchJob], Optional[str]], list[BatchOutcome]],
    ) -> None:
        # service 层注入“处理一整批”的回调；保持模块单向依赖，便于测试替身。
        self._process_batch = process_batch
        self._states: dict[str, _PlateState] = {}
        self._states_lock = threading.Lock()

    def _get_state(self, plate_no: str) -> _PlateState:
        state = self._states.get(plate_no)
        if state is None:
            with self._states_lock:
                state = self._states.get(plate_no)
                if state is None:
                    state = _PlateState(plate_no)
                    self._states[plate_no] = state
        return state

    def submit(
        self,
        plate_no: str,
        payload: dict[str, Any],
        db_path: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> BatchOutcome:
        """提交一笔补录并阻塞等待其所在批次处理完毕。"""
        state = self._get_state(plate_no)
        job = BatchJob(plate_no=plate_no, payload=payload, db_path=db_path)
        with state.lock:
            state.stats.submitted += 1
            state.queue.append(job)
            if not state.has_worker:
                # 无积压：本笔将作为单笔批被直接处理。
                state.has_worker = True
                threading.Thread(
                    target=self._worker_loop,
                    args=(state,),
                    name=f"batch-worker-{plate_no}",
                    daemon=True,
                ).start()
        if not job.wait(timeout):
            # 理论上不会发生（worker 必然结算每个 job）；兜底避免请求悬挂。
            return BatchOutcome(
                batch_error=ApiErrorLike(
                    500, "batch_timeout", f"钢板 {plate_no!r} 合批处理等待超时"
                )
            )
        assert job.outcome is not None
        return job.outcome

    def _worker_loop(self, state: _PlateState) -> None:
        """该板的工作线程：在锁内摘批、锁外核算，直到队列排空。"""
        try:
            while True:
                with state.lock:
                    if not state.queue:
                        state.has_worker = False
                        state.processing = False
                        return
                    # 关键：摘批与入队在同一把锁内。提交者持锁入队后才能
                    # 看到 processing=True，因此一批在途期间到达的补录不可能
                    # 被拆成多个单笔批，必然与其他等待者合成下一批。
                    batch = state.queue
                    state.queue = []
                    state.processing = True
                    size = len(batch)
                    state.stats.batches += 1
                    if size == 1:
                        state.stats.single_batches += 1
                    else:
                        state.stats.coalesced_batches += 1
                    state.stats.max_batch_size = max(state.stats.max_batch_size, size)

                # 锁外执行整批事务（SQLite BEGIN IMMEDIATE 负责跨连接串行）。
                db_path = batch[0].db_path
                try:
                    outcomes = self._process_batch(state.plate_no, batch, db_path)
                except Exception as exc:  # noqa: BLE001 - 兜底：绝不让请求悬挂
                    outcomes = [
                        BatchOutcome(
                            batch_error=ApiErrorLike(
                                500,
                                "batch_failed",
                                f"合批处理失败，整批未入库：{exc}",
                            )
                        )
                        for _ in batch
                    ]
                # 防御：回调契约要求逐笔返回；长度不符时补齐失败结局，
                # 保证每个 job 一定会被 complete、请求线程不会悬挂。
                if len(outcomes) != len(batch):
                    outcomes = list(outcomes)[:len(batch)] + [
                        BatchOutcome(
                            batch_error=ApiErrorLike(
                                500,
                                "batch_failed",
                                "合批回调返回数量与批内作业数不符，整批按失败处理",
                            )
                        )
                        for _ in range(len(batch) - len(outcomes))
                    ]

                accepted = rejected = failures = 0
                for job, outcome in zip(batch, outcomes):
                    if outcome.ok:
                        accepted += 1
                    elif outcome.rejected is not None:
                        rejected += 1
                    else:
                        failures += 1
                    job.complete(outcome)
                with state.lock:
                    state.stats.accepted += accepted
                    state.stats.rejected += rejected
                    state.stats.batch_failures += failures
                    state.processing = bool(state.queue)
        finally:
            with state.lock:
                if not state.queue:
                    state.has_worker = False
                    state.processing = False
                else:  # pragma: no cover - 兜底：有遗留则重启一轮
                    state.has_worker = True
                    threading.Thread(
                        target=self._worker_loop,
                        args=(state,),
                        name=f"batch-worker-{state.plate_no}",
                        daemon=True,
                    ).start()

    def stats(self, plate_no: str) -> Optional[PlateStats]:
        state = self._states.get(plate_no)
        if state is None:
            return None
        with state.lock:
            # 返回快照值对象，避免外部读到可变内部状态。
            return PlateStats(
                submitted=state.stats.submitted,
                batches=state.stats.batches,
                single_batches=state.stats.single_batches,
                coalesced_batches=state.stats.coalesced_batches,
                max_batch_size=state.stats.max_batch_size,
                accepted=state.stats.accepted,
                rejected=state.stats.rejected,
                batch_failures=state.stats.batch_failures,
            )

    def reset(self) -> None:
        """清空全部板级队列与计数（仅供测试隔离使用）。

        先等待所有在途批处理（线程已在测试用例内被 join）排空，再丢弃板级
        状态，避免与仍在运行的 worker 发生竞态。
        """
        import time

        for _ in range(200):
            with self._states_lock:
                states = list(self._states.values())
            busy = False
            for state in states:
                with state.lock:
                    if state.has_worker:
                        busy = True
            if not busy:
                break
            time.sleep(0.02)
        with self._states_lock:
            for state in self._states.values():
                with state.lock:
                    state.queue = []
                    state.has_worker = False
            self._states.clear()
