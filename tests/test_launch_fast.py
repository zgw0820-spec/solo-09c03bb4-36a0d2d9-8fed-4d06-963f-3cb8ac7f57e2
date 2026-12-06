"""启动失败计数/跳过补测、快速退出判定、启动期并行与额度上限的回归测试。

对应需求：
- 命令实际启动才计数；启动失败列出用例和原因、本轮跳过、不扣额度、不当断言失败；
- 按剩余额度另选能补齐缺测的用例；真正的断言失败仍熔断；
- 快速退出（含退出极快导致 pgid 已回收）按退出码与时限判定，不报执行异常；
- 等待启动结果期间并行上限 2、启动次数上限仍然守住。
"""
import asyncio
import sys

import pytest
from httpx import ASGITransport, AsyncClient

import app.scheduler as scheduler_mod
from app.main import app
from app.runner import LaunchError, launch_command, run_command
from app.scheduler import RoundManager
from app.tests.registry import REGISTRY, TestCase

PY = sys.executable


async def _wait(rd):
    await rd._task
    return rd.to_dict()


async def _poll_settled(client: AsyncClient, rid: str, ticks: int = 300):
    final = None
    for _ in range(ticks):
        r = await client.get(f"/api/rounds/{rid}")
        final = r.json()
        if final["settled"]:
            return final
        await asyncio.sleep(0.1)
    raise AssertionError(f"轮次 {rid} 未在限定时间内收尾: {final and final['status']}")


# ---------------------------------------------------------------- runner 层


def test_launch_failure_returns_launch_failed_result(tmp_path):
    missing = str(tmp_path / "collect-check-missing")
    result = asyncio.run(run_command("lf", [missing], 5.0))
    assert result.status == "launch_failed"
    assert result.exit_code is None
    assert result.timed_out is False
    assert result.launch_error is not None
    assert "FileNotFoundError" in result.launch_error


def test_launch_command_raises_launch_error(tmp_path):
    missing = str(tmp_path / "no-such-program")
    with pytest.raises(LaunchError) as exc_info:
        asyncio.run(launch_command("lf", [missing]))
    assert exc_info.value.case_id == "lf"
    assert "FileNotFoundError" in exc_info.value.reason


def test_fast_exiting_concurrent_commands_all_pass():
    """回归：极快退出的进程在并发下曾因 getpgid 命中 ESRCH 被报成执行异常。"""

    async def main():
        async def one(i: int, cmd: list[str]) -> str:
            result = await run_command(f"fast-{i}", cmd, 5.0)
            return result.status

        native = await asyncio.gather(*[one(i, ["/bin/true"]) for i in range(24)])
        pyfast = await asyncio.gather(
            *[one(100 + i, [PY, "-c", "import sys; sys.exit(0)"]) for i in range(24)]
        )
        return native, pyfast

    native, pyfast = asyncio.run(main())
    assert all(s == "passed" for s in native)
    assert all(s == "passed" for s in pyfast)


def test_fast_nonzero_exit_judged_by_exit_code():
    result = asyncio.run(
        run_command("fast-fail", [PY, "-c", "import sys; sys.exit(7)"], 5.0)
    )
    assert result.status == "failed"
    assert result.exit_code == 7
    assert not result.timed_out


# ------------------------------------------------------------- scheduler 层


async def test_launch_failure_skips_without_quota_and_retests(monkeypatch, tmp_path):
    broken = TestCase(
        "lf-collect", "启动失败样例", [str(tmp_path / "missing-check")], ("collect",), 5.0, 5
    )
    ok = TestCase(
        "ok-collect", "采集补测", [PY, "-c", "print('collect ok')"], ("collect",), 5.0, 20
    )
    monkeypatch.setattr(scheduler_mod, "all_cases", lambda: [broken, ok])

    manager = RoundManager()
    rd = manager.start_round(["collect"], 2)
    d = await _wait(rd)

    assert d["status"] == "passed"
    # 只有补测用例真正启动：启动失败不扣额度
    assert d["started_count"] == 1
    assert d["launch_failed_case_ids"] == ["lf-collect"]
    assert d["launch_failures"][0]["reason"]
    assert d["launch_failures"][0]["case_id"] == "lf-collect"
    assert [r["case_id"] for r in d["results"]] == ["ok-collect"]
    assert d["failed_case_ids"] == []
    kinds = [e["kind"] for e in d["events"]]
    assert "launch_failed" in kinds
    assert "abort" not in kinds  # 启动失败不得触发断言熔断


async def test_launch_failure_does_not_consume_single_budget(monkeypatch, tmp_path):
    broken = TestCase(
        "lf-collect", "启动失败样例", [str(tmp_path / "missing-check")], ("collect",), 5.0, 5
    )
    ok = TestCase(
        "ok-collect", "采集补测", [PY, "-c", "print('collect ok')"], ("collect",), 5.0, 20
    )
    monkeypatch.setattr(scheduler_mod, "all_cases", lambda: [broken, ok])

    manager = RoundManager()
    rd = manager.start_round(["collect"], 1)  # 唯一额度必须留给真正能跑的补测
    d = await _wait(rd)

    assert d["status"] == "passed"
    assert d["started_count"] == 1
    assert [r["case_id"] for r in d["results"]] == ["ok-collect"]
    assert d["launch_failed_case_ids"] == ["lf-collect"]


async def test_all_candidates_fail_to_launch_lists_missing(monkeypatch, tmp_path):
    broken_a = TestCase(
        "lf-a", "启动失败A", [str(tmp_path / "a-missing")], ("collect",), 5.0, 5
    )
    broken_b = TestCase(
        "lf-b", "启动失败B", [str(tmp_path / "b-missing")], ("collect",), 5.0, 10
    )
    monkeypatch.setattr(scheduler_mod, "all_cases", lambda: [broken_a, broken_b])

    manager = RoundManager()
    rd = manager.start_round(["collect"], 3)
    d = await _wait(rd)

    assert d["status"] == "failed"
    assert d["started_count"] == 0  # 没有任何命令真正启动
    assert set(d["launch_failed_case_ids"]) == {"lf-a", "lf-b"}
    assert d["failed_case_ids"] == []  # 启动失败不是断言失败
    assert d["missing_at_finish"] == ["collect"]
    assert "缺测模块: collect" in d["reason"]


async def test_launch_failure_keeps_parallel_cap_and_runs_two(monkeypatch, tmp_path):
    broken = TestCase(
        "lf-collect", "启动失败", [str(tmp_path / "missing")], ("collect",), 5.0, 5
    )
    slow_collect = TestCase(
        "slow-collect", "慢采集", [PY, "-c", "import time; time.sleep(1.0)"], ("collect",), 5.0, 10
    )
    slow_cache = TestCase(
        "slow-cache", "慢缓存", [PY, "-c", "import time; time.sleep(1.0)"], ("cache",), 5.0, 20
    )
    monkeypatch.setattr(scheduler_mod, "all_cases", lambda: [broken, slow_collect, slow_cache])

    manager = RoundManager()
    rd = manager.start_round(["collect", "cache"], 3)
    peak = 0
    while not rd._task.done():
        peak = max(peak, len(rd._in_flight))
        await asyncio.sleep(0.02)
    d = await _wait(rd)

    assert peak <= 2
    assert d["status"] == "passed"
    assert d["started_count"] == 2  # 两条慢命令实际启动；broken 不计数
    assert d["launch_failed_case_ids"] == ["lf-collect"]
    assert d["elapsed_seconds"] < 2.5  # 两条 1s 命令真并行


async def test_true_assertion_failure_still_aborts_after_launch_failure(monkeypatch, tmp_path):
    broken = TestCase(
        "lf-report", "启动失败", [str(tmp_path / "missing")], ("report",), 5.0, 5
    )
    assert_fail = TestCase(
        "assert-report", "断言失败", [PY, "-c", "import sys; sys.exit(1)"], ("report",), 5.0, 10
    )
    retest = TestCase(
        "pass-report", "本不应被派发的补测", [PY, "-c", "print('should not run')"], ("report",), 5.0, 20
    )
    monkeypatch.setattr(scheduler_mod, "all_cases", lambda: [broken, assert_fail, retest])

    manager = RoundManager()
    rd = manager.start_round(["report"], 5)
    d = await _wait(rd)

    assert d["status"] == "failed"
    assert d["launch_failed_case_ids"] == ["lf-report"]  # 启动失败照常列出
    assert d["failed_case_ids"] == ["assert-report"]  # 真正的断言失败仍熔断
    assert d["started_count"] == 1  # 只启动了断言失败用例
    assert [r["case_id"] for r in d["results"]] == ["assert-report"]


# ------------------------------------------------------------------- API 层


@pytest.mark.asyncio
async def test_meta_includes_new_demo_cases():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as client:
        resp = await client.get("/api/meta")
    assert resp.status_code == 200
    ids = {c["id"] for c in resp.json()["cases"]}
    assert "collect-launch-fail-001" in ids
    assert "cache-quick-001" in ids
    assert REGISTRY["cache-quick-001"].command[-1].endswith("quick_exit_pass.py")


@pytest.mark.asyncio
async def test_api_demo_launch_failure_then_retest():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as client:
        resp = await client.post(
            "/api/rounds",
            json={
                "modules": ["collect"],
                "max_launches": 2,
                "case_ids": ["collect-launch-fail-001", "collect-basic-002"],
            },
        )
        assert resp.status_code == 200
        rid = resp.json()["id"]
        d = await _poll_settled(client, rid)

    assert d["settled"] is True
    assert d["status"] == "passed"
    assert d["started_count"] == 1
    assert d["max_launches"] == 2
    assert d["launch_failed_case_ids"] == ["collect-launch-fail-001"]
    failure = d["launch_failures"][0]
    assert failure["reason"] and "FileNotFoundError" in failure["reason"]
    assert failure["command"][-1] == "/opt/gateway-ci/bin/collect-check"
    assert [r["case_id"] for r in d["results"]] == ["collect-basic-002"]
    assert d["failed_case_ids"] == []


@pytest.mark.asyncio
async def test_api_demo_quick_exit_passes():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as client:
        resp = await client.post(
            "/api/rounds",
            json={"modules": ["cache"], "max_launches": 1, "case_ids": ["cache-quick-001"]},
        )
        assert resp.status_code == 200
        rid = resp.json()["id"]
        d = await _poll_settled(client, rid)

    assert d["settled"] is True
    assert d["status"] == "passed"
    assert d["started_count"] == 1
    assert d["launch_failures"] == []
    row = d["results"][0]
    assert row["case_id"] == "cache-quick-001"
    assert row["status"] == "passed"
    assert row["exit_code"] == 0
    assert row["duration"] < 1.0


@pytest.mark.asyncio
async def test_api_default_cache_round_runs_quick_sample_first():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as client:
        resp = await client.post("/api/rounds", json={"modules": ["cache"], "max_launches": 3})
        assert resp.status_code == 200
        rid = resp.json()["id"]
        d = await _poll_settled(client, rid)

    assert d["status"] == "passed"
    assert d["results"][0]["case_id"] == "cache-quick-001"
    assert d["results"][0]["status"] == "passed"


@pytest.mark.asyncio
async def test_api_default_collect_round_reports_launch_failure_and_still_passes():
    """页面普通勾选采集（不带 case_ids）：启动失败被列出且不扣额度，
    随后超时样例被杀、基础补测通过，整轮放行。"""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as client:
        resp = await client.post("/api/rounds", json={"modules": ["collect"], "max_launches": 3})
        assert resp.status_code == 200
        rid = resp.json()["id"]
        d = await _poll_settled(client, rid)

    assert d["settled"] is True
    assert d["status"] == "passed"
    assert d["launch_failed_case_ids"] == ["collect-launch-fail-001"]
    assert d["started_count"] == 2  # collect-timeout-001 + collect-basic-002
    assert [r["case_id"] for r in d["results"]] == [
        "collect-timeout-001",
        "collect-basic-002",
    ]
    assert d["failed_case_ids"] == []


@pytest.mark.asyncio
async def test_api_reject_unknown_case_ids():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as client:
        resp = await client.post(
            "/api/rounds", json={"modules": ["cache"], "max_launches": 1, "case_ids": ["nope"]}
        )
    assert resp.status_code == 400
