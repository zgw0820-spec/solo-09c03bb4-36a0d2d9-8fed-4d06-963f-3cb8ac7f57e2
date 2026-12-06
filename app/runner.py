"""子进程执行器：新进程组启动，超时终止命令及其全部子进程。

启动与监控拆成两步：
- :func:`launch_command` 只负责真正拉起进程。命令不存在 / 无权限等
  “未能启动”的情况抛 :class:`LaunchError`，调用方据此区分
  “启动失败”与“启动后断言失败”，且只有启动成功才计数。
- :func:`monitor_command` 负责等待退出、超时杀整组、采集输出。

注意：进程退出极快时，asyncio 的子进程回收线程可能在
``create_subprocess_exec`` 返回后、``os.getpgid`` 之前就把 pid 回收，
此时 ``os.getpgid`` 抛 ``ProcessLookupError``。进程**确实已经启动**，
不能当成执行异常；这里把 pgid 视为未知（None），后续照常按退出码与
时限判定。
"""
from __future__ import annotations

import asyncio
import os
import signal
import time
from dataclasses import dataclass

TERM_GRACE_SECONDS = 2.0
OUTPUT_LIMIT = 8192


class LaunchError(Exception):
    """命令未能启动（exec 阶段失败：可执行文件不存在、无权限等）。

    与“进程启动后以非零码退出”的断言失败有本质区别：本轮不扣启动额度、
    不计断言失败，调度器跳过该用例并另选补测。
    """

    def __init__(self, case_id: str, command: list[str], cause: OSError):
        self.case_id = case_id
        self.command = list(command)
        self.cause = cause
        self.reason = f"{type(cause).__name__}: {cause}"
        super().__init__(f"{case_id} 启动失败（{' '.join(command)}）：{self.reason}")


@dataclass
class RunResult:
    case_id: str
    command: list[str]
    started_at: float
    finished_at: float
    duration: float
    exit_code: int | None
    timed_out: bool
    killed_pids: list[int]
    stdout: str
    stderr: str
    status: str  # passed / failed / timeout / launch_failed
    launch_error: str | None = None

    def to_dict(self) -> dict:
        return {
            "case_id": self.case_id,
            "command": self.command,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration": round(self.duration, 3),
            "exit_code": self.exit_code,
            "timed_out": self.timed_out,
            "killed_pids": self.killed_pids,
            "stdout": self.stdout,
            "stderr": self.stderr,
            "status": self.status,
            "launch_error": self.launch_error,
        }


@dataclass
class LaunchedProcess:
    """一次已确认成功的启动句柄。"""

    case_id: str
    command: list[str]
    proc: asyncio.subprocess.Process
    pgid: int | None  # 极快退出且已被回收时可能为 None
    started_at: float


def _truncate(text: str) -> str:
    if len(text) <= OUTPUT_LIMIT:
        return text
    head = text[: OUTPUT_LIMIT // 2]
    tail = text[-OUTPUT_LIMIT // 2 :]
    return f"{head}\n...[输出过长，已截断]...\n{tail}"


async def launch_command(
    case_id: str,
    command: list[str],
    on_event=None,
) -> LaunchedProcess:
    """真正执行 exec 拉起命令；启动失败抛 :class:`LaunchError`。"""
    started = time.monotonic()
    try:
        # 新会话 -> 独立进程组，组首进程 pid == pgid，子进程同组
        proc = await asyncio.create_subprocess_exec(
            *command,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
    except OSError as exc:
        # FileNotFoundError（程序不存在）、PermissionError（无执行权限）等：
        # 命令根本没有启动，绝不能记成断言失败。
        raise LaunchError(case_id, command, exc) from exc

    try:
        pgid = os.getpgid(proc.pid)
    except ProcessLookupError:
        # 退出太快且已被回收：进程确实启动过，pgid 已无意义。
        pgid = None

    if on_event:
        target = f"进程组 {pgid}" if pgid is not None else "进程已快速退出（pgid 已回收）"
        on_event("dispatch", f"启动 {case_id}（{target}）: {' '.join(command)}")

    return LaunchedProcess(
        case_id=case_id,
        command=list(command),
        proc=proc,
        pgid=pgid,
        started_at=started,
    )


async def monitor_command(
    handle: LaunchedProcess,
    timeout: float,
    on_event=None,
) -> RunResult:
    """等待已启动进程退出；超时则 SIGTERM/SIGKILL 整个进程组。"""
    case_id = handle.case_id
    command = handle.command
    proc = handle.proc
    pgid = handle.pgid
    started = handle.started_at

    timed_out = False
    killed_pids: list[int] = []
    try:
        await asyncio.wait_for(proc.wait(), timeout=timeout)
    except asyncio.TimeoutError:
        timed_out = True
        if on_event:
            on_event("timeout", f"{case_id} 超过 {timeout}s 时限，终止进程组 {pgid}")
        if pgid is not None:
            killed_pids = await _kill_process_group(pgid, proc, on_event, case_id)
        else:
            # 理论上不会走到：pgid 拿不到说明进程已退出回收，wait 不会超时。
            if proc.returncode is None:
                await proc.wait()

    # 确保管道已关闭、子进程完全回收（全部退出才腾出名额）
    stdout_b, stderr_b = await proc.communicate()
    finished = time.monotonic()

    stdout = _truncate(stdout_b.decode(errors="replace"))
    stderr = _truncate(stderr_b.decode(errors="replace"))

    if timed_out:
        status = "timeout"
    elif proc.returncode == 0:
        status = "passed"
    else:
        # 进程确实启动并退出：非零退出码就是断言/执行失败，按退出码判定。
        status = "failed"

    return RunResult(
        case_id=case_id,
        command=command,
        started_at=started,
        finished_at=finished,
        duration=finished - started,
        exit_code=proc.returncode,
        timed_out=timed_out,
        killed_pids=killed_pids,
        stdout=stdout,
        stderr=stderr,
        status=status,
    )


async def run_command(
    case_id: str,
    command: list[str],
    timeout: float,
    on_event=None,
) -> RunResult:
    """一次性执行入口（兼容旧调用与自测）。

    启动失败不抛异常，返回 ``status="launch_failed"`` 的结果，
    由调度器/调用方决定跳过与补测。
    """
    started = time.monotonic()
    try:
        handle = await launch_command(case_id, command, on_event)
    except LaunchError as exc:
        finished = time.monotonic()
        return RunResult(
            case_id=case_id,
            command=list(command),
            started_at=started,
            finished_at=finished,
            duration=finished - started,
            exit_code=None,
            timed_out=False,
            killed_pids=[],
            stdout="",
            stderr=exc.reason,
            status="launch_failed",
            launch_error=exc.reason,
        )
    return await monitor_command(handle, timeout, on_event)


async def _kill_process_group(pgid: int, proc, on_event, case_id: str) -> list[int]:
    """SIGTERM 宽限后 SIGKILL 整个进程组，轮询直到组内进程全部退出。"""
    killed: list[int] = []

    def _alive_pids() -> list[int]:
        pids: list[int] = []
        for name in os.listdir("/proc"):
            if not name.isdigit():
                continue
            pid = int(name)
            try:
                if os.getpgid(pid) == pgid:
                    pids.append(pid)
            except (ProcessLookupError, PermissionError):
                continue
        return pids

    try:
        os.killpg(pgid, signal.SIGTERM)
        if on_event:
            on_event("kill", f"{case_id} 已向进程组 {pgid} 发送 SIGTERM")
    except ProcessLookupError:
        return killed

    # 等待宽限期，每 100ms 检查一次
    deadline = asyncio.get_running_loop().time() + TERM_GRACE_SECONDS
    while asyncio.get_running_loop().time() < deadline:
        await asyncio.sleep(0.1)
        if not _alive_pids():
            break

    survivors = _alive_pids()
    if survivors:
        try:
            os.killpg(pgid, signal.SIGKILL)
            killed.extend(survivors)
            if on_event:
                on_event(
                    "kill",
                    f"{case_id} SIGTERM 未退出，SIGKILL 强制回收: {survivors}",
                )
        except ProcessLookupError:
            pass

    # 全部退出才返回：轮询确认进程组已不存在
    for _ in range(50):
        if not _alive_pids():
            break
        await asyncio.sleep(0.05)

    if proc.returncode is None:
        await proc.wait()
    return killed
