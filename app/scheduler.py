"""单轮测试调度器。

规则实现：
- 一轮一跑，最多并行两条命令，命令（含超时后的整个进程组）全部退出才释放名额；
- **命令实际启动成功才计入启动次数**；启动失败（程序不存在/无权限等）不扣额度、
  不算断言失败，列出用例与原因，本轮跳过该用例，并按剩余额度另选可补齐缺测的用例；
- 快速退出的用例按真实退出码与时限判定（退出太快导致 pgid 已回收也不报执行异常）；
- 每次派发后，缺测模块必须仍能由在途用例 + 剩余额度内的用例补齐（集合覆盖可行性）；
- 超时不计覆盖，自动另选用例补测；
- 只有“进程已启动但退出码非 0（非超时）”才是断言失败，出现后停止派发新用例，
  等在途用例收尾，本轮不放行；启动失败不触发熔断；
- 收尾后各选中模块都有用例通过且无断言失败才放行，否则列出失败用例和/或缺测模块。
"""
from __future__ import annotations

import asyncio
import time
import uuid
from itertools import combinations

from .runner import LaunchError, launch_command, monitor_command
from .tests.registry import MODULES, TestCase, all_cases

MAX_PARALLEL = 2


def _min_cover_len(missing: frozenset[str], cases: list[TestCase]) -> int | None:
    """返回覆盖 missing 所需的最少用例数；无法覆盖返回 None。"""
    if not missing:
        return 0
    useful = [c for c in cases if frozenset(c.modules) & missing]
    for k in range(1, len(useful) + 1):
        for combo in combinations(useful, k):
            covered: set[str] = set()
            for c in combo:
                covered.update(c.modules)
            if missing <= covered:
                return k
    return None


class Round:
    def __init__(
        self,
        selected_modules: list[str],
        max_launches: int,
        case_ids: list[str] | None = None,
    ):
        self.id = uuid.uuid4().hex[:12]
        self.selected_modules = list(selected_modules)
        self.max_launches = max_launches
        # 可选：把本轮候选限定为指定用例（页面“一键试跑样例”使用）；None 表示全量注册表
        self.case_filter: frozenset[str] | None = (
            frozenset(case_ids) if case_ids else None
        )
        self.status = "running"  # running / passed / failed
        self.started_count = 0  # 仅统计“实际启动成功”的命令
        self.results: list[dict] = []
        self.events: list[dict] = []
        self.covered_modules: set[str] = set()
        self.failed_case_ids: list[str] = []
        self.timeout_case_ids: list[str] = []
        # 启动失败（命令未能拉起）的用例：单独列出，不进 results、不计断言失败
        self.launch_failed_case_ids: list[str] = []
        self.launch_failures: list[dict] = []
        self.missing_at_finish: list[str] = []
        self.reason = ""
        self.started_at = time.monotonic()
        self.finished_at: float | None = None
        self.settled = False  # 调度与在途用例全部落定后置 True，避免轮询读到收尾中间态
        self._slot_queue: asyncio.Queue = asyncio.Queue()
        self._in_flight: set[asyncio.Task] = set()
        self._inflight_case: dict[asyncio.Task, TestCase] = {}
        self._assertion_abort = False
        self._task: asyncio.Task | None = None

    def log(self, kind: str, message: str) -> None:
        self.events.append(
            {"at": round(time.monotonic() - self.started_at, 3), "kind": kind, "message": message}
        )

    def elapsed(self) -> float:
        end = self.finished_at if self.finished_at is not None else time.monotonic()
        return round(end - self.started_at, 3)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "status": self.status,
            "selected_modules": self.selected_modules,
            "max_launches": self.max_launches,
            "max_parallel": MAX_PARALLEL,
            "case_ids": sorted(self.case_filter) if self.case_filter is not None else None,
            "started_count": self.started_count,
            "covered_modules": sorted(self.covered_modules),
            "missing_modules": sorted(set(self.selected_modules) - self.covered_modules),
            "failed_case_ids": list(self.failed_case_ids),
            "timeout_case_ids": list(self.timeout_case_ids),
            "launch_failed_case_ids": list(self.launch_failed_case_ids),
            "launch_failures": list(self.launch_failures),
            "missing_at_finish": list(self.missing_at_finish),
            "reason": self.reason,
            "elapsed_seconds": self.elapsed(),
            "in_flight": len(self._in_flight),
            "settled": self.settled,
            "events": list(self.events),
            "results": list(self.results),
        }


class RoundManager:
    def __init__(self) -> None:
        self.current: Round | None = None
        self.history: list[dict] = []

    def start_round(
        self,
        selected_modules: list[str],
        max_launches: int,
        case_ids: list[str] | None = None,
    ) -> Round:
        if self.current is not None and not self.current.settled:
            raise RuntimeError("上一轮测试尚未收尾，请等待结束后再发起新一轮")
        round_obj = Round(selected_modules, max_launches, case_ids=case_ids)
        self.current = round_obj
        round_obj._task = asyncio.create_task(self._run(round_obj))
        return round_obj

    def get_round(self, round_id: str) -> Round | None:
        if self.current and self.current.id == round_id:
            return self.current
        for snapshot in self.history:
            if snapshot["id"] == round_id:
                return _HistoricalRound(snapshot)
        return None

    async def _run(self, round_obj: Round) -> None:
        try:
            await self._schedule(round_obj)
        except Exception as exc:  # 防御性兜底：异常也要让轮次收尾
            round_obj.status = "failed"
            round_obj.reason = f"调度器异常: {exc!r}"
            round_obj.log("error", round_obj.reason)
        finally:
            round_obj.finished_at = time.monotonic()
            if round_obj.status == "running":
                round_obj.status = "failed"
                round_obj.reason = round_obj.reason or "轮次未达放行条件"
            round_obj.settled = True
            self.history.append(round_obj.to_dict())

    async def _schedule(self, rd: Round) -> None:
        selected = frozenset(rd.selected_modules)
        ordered = all_cases()
        if rd.case_filter is not None:
            ordered = [c for c in ordered if c.id in rd.case_filter]
        used: set[str] = set()  # 已派发或已确认启动失败而跳过的用例 id

        rd.log("start", f"本轮选中模块 {sorted(selected)}，启动次数上限 {rd.max_launches}，并行上限 {MAX_PARALLEL}")

        while True:
            if rd._assertion_abort:
                rd.log("abort", "已出现断言失败，停止派发新用例，等待在途用例收尾")
                break

            missing = selected - rd.covered_modules
            if not missing:
                rd.log("covered", "所有选中模块均已被通过用例覆盖")
                break

            # 在途用例已负责的模块视为“可由在途补齐”，不重复派发
            inflight_modules = self._inflight_modules(rd) & selected
            unaddressed = frozenset(missing - inflight_modules)

            if not unaddressed:
                # 缺测模块均已有在途用例负责：等其收尾后再判定，不能直接结束
                await self._wait_one_slot(rd)
                continue

            budget = rd.max_launches - rd.started_count
            if budget <= 0:
                # 额度用尽但仍有在途：先等在途收尾，它们可能补齐缺测
                if rd._in_flight:
                    await self._wait_one_slot(rd)
                    continue
                rd.log("budget", f"启动额度已用尽，仍缺测 {sorted(missing)}")
                break

            available = [
                c for c in ordered if c.id not in used and frozenset(c.modules) & unaddressed
            ]
            need = _min_cover_len(unaddressed, available)
            if need is None or need > budget:
                # 还有在途用例时先等其收尾（可能覆盖部分缺测），之后重新评估
                if rd._in_flight:
                    await self._wait_one_slot(rd)
                    continue
                if need is None:
                    detail = "剩余候选中没有能覆盖全部缺测模块的用例"
                else:
                    detail = f"至少还需 {need} 条用例"
                rd.log(
                    "infeasible",
                    f"剩余额度 {budget} 内无法补齐缺测模块 {sorted(unaddressed)}（{detail}）",
                )
                break

            choice = self._pick_feasible(unaddressed, available, budget)
            if choice is None:
                if rd._in_flight:
                    await self._wait_one_slot(rd)
                    continue
                rd.log("infeasible", f"不存在保持可行性的派发选择，缺测 {sorted(unaddressed)}")
                break

            # 名额控制必须在“等待启动结果”之前守住：在途达到 2 条时等待，
            # 命令及其整个进程组全部退出才腾出名额。
            if len(rd._in_flight) >= MAX_PARALLEL:
                await self._wait_one_slot(rd)
                continue

            # 先占位标记，保证启动失败的用例本轮不会被再次选中（本轮跳过该用例）
            used.add(choice.id)
            rd.log(
                "plan",
                f"计划派发 {choice.id}（覆盖 {list(choice.modules)}，时限 {choice.timeout}s，"
                f"当前实际启动 {rd.started_count}/{rd.max_launches}），等待命令实际启动",
            )

            # 启动握手：launch_command 成功返回才说明命令真正拉起；
            # 这里 await 期间调度循环不并发派发，并行/额度上限不会被突破。
            try:
                handle = await launch_command(
                    choice.id,
                    choice.command,
                    on_event=lambda kind, msg, r=rd: r.log(kind, msg),
                )
            except LaunchError as exc:
                self._record_launch_failure(rd, choice, exc)
                # 不增加 started_count（命令未启动）、不设置断言熔断；
                # choice.id 已在 used 中 -> 下一轮按剩余额度另选补测用例。
                await asyncio.sleep(0)
                continue

            # 命令实际启动成功，此刻才扣减一次启动额度
            rd.started_count += 1
            rd.log(
                "launch_count",
                f"{choice.id} 已实际启动，启动计数 {rd.started_count}/{rd.max_launches}",
            )

            task = asyncio.create_task(
                monitor_command(
                    handle,
                    choice.timeout,
                    on_event=lambda kind, msg, r=rd: r.log(kind, msg),
                )
            )
            rd._in_flight.add(task)
            rd._inflight_case[task] = choice
            task.add_done_callback(lambda t, r=rd, c=choice: self._on_done(r, c, t))

            # 让出一次事件循环，使已完成用例的回调先于下一轮判定执行
            await asyncio.sleep(0)

        # 调度循环已结束：等已启动但尚未收尾的用例全部退出（全部退出才腾名额/定结论）
        if rd._in_flight:
            rd.log("drain", f"等待 {len(rd._in_flight)} 条在途用例全部退出")
            await asyncio.gather(*list(rd._in_flight), return_exceptions=True)

        self._finalize(rd)

    @staticmethod
    def _record_launch_failure(rd: Round, case: TestCase, exc: LaunchError) -> None:
        """登记一次“命令未能启动”：列出用例与原因，但不视为断言失败。"""
        entry = {
            "case_id": case.id,
            "title": case.title,
            "modules": list(case.modules),
            "command": list(case.command),
            "reason": exc.reason,
            "at": round(time.monotonic() - rd.started_at, 3),
        }
        rd.launch_failures.append(entry)
        rd.launch_failed_case_ids.append(case.id)
        rd.log(
            "launch_failed",
            f"{case.id} 未能启动，本轮跳过该用例且不扣启动额度（原因：{exc.reason}）；"
            f"将按剩余额度另选可补齐 {list(case.modules)} 的用例",
        )

    @staticmethod
    def _inflight_modules(rd: Round) -> frozenset[str]:
        modules: set[str] = set()
        for case in rd._inflight_case.values():
            modules.update(case.modules)
        return frozenset(modules)

    async def _wait_one_slot(self, rd: Round) -> None:
        """等待一条在途用例完全退出（其进程组全部回收、回调投递名额信号后才返回）。"""
        if not rd._in_flight:
            return
        # 排空此前未被消费的完成信号（在途为空时产生的陈旧信号不能放行本次等待）
        while True:
            try:
                rd._slot_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
        if len(rd._in_flight) >= MAX_PARALLEL:
            rd.log("slot", f"并行名额已满（{MAX_PARALLEL} 条），等待在途用例退出")
        await rd._slot_queue.get()

    def _pick_feasible(
        self,
        missing: frozenset[str],
        available: list[TestCase],
        budget: int,
    ) -> TestCase | None:
        """按优先级挑选第一个“派发后仍可行”的用例。"""
        for case in available:
            new_missing = missing - frozenset(case.modules)
            rest = [c for c in available if c.id != case.id]
            need = _min_cover_len(new_missing, rest)
            if need is not None and need <= budget - 1:
                return case
        return None

    def _on_done(self, rd: Round, case: TestCase, task: asyncio.Task) -> None:
        try:
            result = task.result()
        except Exception as exc:  # 执行器本身异常，按失败处理
            rd.log("error", f"{case.id} 执行异常: {exc!r}")
            rd._assertion_abort = True
            rd.failed_case_ids.append(case.id)
            rd._in_flight.discard(task)
            rd._inflight_case.pop(task, None)
            self._maybe_open_slot(rd)
            return

        payload = result.to_dict()
        rd.results.append(payload)
        rd.log(
            "finish",
            f"{case.id} 结束：{result.status}，耗时 {result.duration:.2f}s，退出码 {result.exit_code}",
        )

        if result.status == "passed":
            gained = frozenset(case.modules) & frozenset(rd.selected_modules)
            rd.covered_modules.update(gained)
            rd.log("coverage", f"{case.id} 通过，模块覆盖增加 {sorted(gained)}")
        elif result.status == "timeout":
            rd.timeout_case_ids.append(case.id)
            rd.log("retest", f"{case.id} 超时不计覆盖，将另选用例补测相关模块 {list(case.modules)}")
        elif result.status == "launch_failed":
            # 防御分支：正常路径下启动握手在调度循环内完成，不会走到这里。
            rd.launch_failed_case_ids.append(case.id)
            rd.launch_failures.append(
                {
                    "case_id": case.id,
                    "title": case.title,
                    "modules": list(case.modules),
                    "command": list(case.command),
                    "reason": result.launch_error or "启动失败",
                    "at": round(time.monotonic() - rd.started_at, 3),
                }
            )
            rd.log(
                "launch_failed",
                f"{case.id} 未能启动，跳过且不计断言失败（原因：{result.launch_error}）",
            )
        else:
            rd.failed_case_ids.append(case.id)
            rd._assertion_abort = True
            rd.log("assertion", f"{case.id} 断言失败（退出码 {result.exit_code}），本轮不再派发新用例")

        rd._in_flight.discard(task)
        rd._inflight_case.pop(task, None)
        self._maybe_open_slot(rd)

    def _maybe_open_slot(self, rd: Round) -> None:
        # 每条用例完全收尾后投递一个名额信号（Queue 无粘性状态，不会误唤醒）
        rd._slot_queue.put_nowait(None)

    def _finalize(self, rd: Round) -> None:
        missing = sorted(frozenset(rd.selected_modules) - rd.covered_modules)
        rd.missing_at_finish = missing

        problems: list[str] = []
        if rd.failed_case_ids:
            problems.append(f"断言失败用例: {', '.join(rd.failed_case_ids)}")
        if missing:
            problems.append(f"缺测模块: {', '.join(missing)}")

        if not problems:
            rd.status = "passed"
            rd.reason = "各选中模块均有用例通过，且无断言失败，放行"
            rd.log("gate", rd.reason)
        else:
            rd.status = "failed"
            rd.reason = "；".join(problems) + "，不予放行"
            rd.log("gate", rd.reason)


class _HistoricalRound:
    """只读的历史轮次快照，供查询接口复用。"""

    def __init__(self, snapshot: dict):
        self._snapshot = snapshot

    def to_dict(self) -> dict:
        return self._snapshot
