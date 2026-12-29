"""Dagster code location: jobs и расписания."""

import pytest

pytest.importorskip("dagster")

from dagster import DefaultScheduleStatus, in_process_executor

from tinvest_signal_engine import futures_orchestration_defs, orchestration_defs


def test_dagster_definitions_exposes_jobs_and_schedules() -> None:
    assert orchestration_defs.threshold_recalc_job.name == "threshold_recalc_job"
    assert (
        orchestration_defs.daily_adaptive_calibration_job.name
        == "daily_adaptive_calibration_job"
    )
    assert orchestration_defs.unary_kafka_poll_once_job.name == "unary_kafka_poll_once_job"
    assert (
        orchestration_defs.bond_convergence_scan_job.name
        == "bond_convergence_scan_job"
    )
    assert (
        orchestration_defs.refresh_liquid_futures_universe_job.name
        == "refresh_liquid_futures_universe_job"
    )
    assert orchestration_defs.daily_threshold_schedule.name == "daily_threshold_recalc"
    assert (
        orchestration_defs.quarter_hourly_unary_schedule.name
        == "market_unary_poll_schedule"
    )
    assert orchestration_defs.defs is not None
    assert orchestration_defs.shfe_daily_positions_job.name == "shfe_daily_positions_job"
    assert orchestration_defs.shfe_daily_positions_schedule.execution_timezone == "Europe/Moscow"
    assert orchestration_defs.shfe_daily_positions_schedule.default_status is DefaultScheduleStatus.RUNNING
    assert orchestration_defs.ruble_daily_positions_job.name == "ruble_daily_positions_job"
    assert orchestration_defs.ruble_daily_positions_schedule.execution_timezone == "Europe/Moscow"
    assert orchestration_defs.ruble_daily_positions_schedule.cron_schedule == "30 8,10 * * 1-5"
    assert orchestration_defs.ruble_daily_positions_schedule.default_status is DefaultScheduleStatus.RUNNING
    assert (
        orchestration_defs.daily_bond_convergence_schedule.name
        == "daily_bond_convergence_scan"
    )
    assert (
        orchestration_defs.daily_threshold_schedule.default_status
        is DefaultScheduleStatus.STOPPED
    )
    assert (
        orchestration_defs.daily_adaptive_calibration_schedule.default_status
        is DefaultScheduleStatus.RUNNING
    )
    assert (
        orchestration_defs.quarter_hourly_unary_schedule.default_status
        is DefaultScheduleStatus.STOPPED
    )
    assert (
        orchestration_defs.daily_bond_convergence_schedule.default_status
        is DefaultScheduleStatus.RUNNING
    )
    assert (
        orchestration_defs.nightly_futures_universe_schedule.default_status
        is DefaultScheduleStatus.RUNNING
    )


def test_all_single_op_jobs_use_in_process_executor() -> None:
    assert orchestration_defs.channel_performance_dashboard_job.executor_def is in_process_executor
    for job_def in orchestration_defs.defs.jobs:
        assert job_def.executor_def is in_process_executor, f"{job_def.name} must use in_process_executor"
    for job_def in futures_orchestration_defs.defs.jobs:
        assert job_def.executor_def is in_process_executor, f"{job_def.name} must use in_process_executor"

    sched = orchestration_defs.channel_performance_dashboard_schedule
    assert sched.cron_schedule == "0 12 * * 6"
    assert sched.execution_timezone == "Europe/Moscow"
    assert sched.default_status is DefaultScheduleStatus.RUNNING


def test_db_hygiene_and_shadow_audit_scheduled_in_orchestration_defs() -> None:
    jobs = {j.name: j for j in orchestration_defs.defs.jobs}
    scheds = {s.name: s for s in orchestration_defs.defs.schedules}

    assert "db_hygiene_job" in jobs
    assert jobs["db_hygiene_job"].executor_def is in_process_executor
    assert jobs["db_hygiene_job"].tags.get("dagster/max_runtime") == "600"
    run_op = next(n for n in jobs["db_hygiene_job"].all_node_defs if n.name == "run_db_hygiene")
    assert run_op.retry_policy is None
    assert "db_hygiene" in scheds
    assert scheds["db_hygiene"].cron_schedule == "15 2 * * *"
    assert scheds["db_hygiene"].execution_timezone == "Europe/Moscow"
    assert scheds["db_hygiene"].default_status is DefaultScheduleStatus.RUNNING

    assert "shadow_promotion_audit_job" in jobs
    assert jobs["shadow_promotion_audit_job"].executor_def is in_process_executor
    assert "shadow_promotion_audit" in scheds
    assert scheds["shadow_promotion_audit"].cron_schedule == "55 23 * * 1-5"
    assert scheds["shadow_promotion_audit"].execution_timezone == "Europe/Moscow"
    assert scheds["shadow_promotion_audit"].default_status is DefaultScheduleStatus.RUNNING


def test_daily_channel_performance_dashboard_scheduled_at_23_msk() -> None:
    for mod in (orchestration_defs, futures_orchestration_defs):
        jobs = {j.name: j for j in mod.defs.jobs}
        scheds = {s.name: s for s in mod.defs.schedules}
        assert "daily_channel_performance_dashboard_job" in jobs
        assert jobs["daily_channel_performance_dashboard_job"].executor_def is in_process_executor
        assert "daily_channel_performance_dashboard" in scheds
        sched = scheds["daily_channel_performance_dashboard"]
        assert sched.cron_schedule == "0 23 * * *"
        assert sched.execution_timezone == "Europe/Moscow"
        assert sched.default_status is DefaultScheduleStatus.RUNNING


def test_stack_health_watchdog_uses_lightweight_module_and_retry_policy() -> None:
    import json
    import subprocess
    import sys
    from types import SimpleNamespace
    from unittest.mock import patch

    from dagster import RetryPolicy, build_op_context

    from tinvest_signal_engine.services import stack_health_watchdog

    jobs = {j.name: j for j in futures_orchestration_defs.defs.jobs}
    watchdog_job = jobs["stack_health_watchdog_job"]
    assert watchdog_job.executor_def is in_process_executor
    assert watchdog_job.tags.get("dagster/max_runtime") == "120"
    watchdog_op = next(
        n for n in watchdog_job.all_node_defs if n.name == "run_stack_health_watchdog"
    )
    assert isinstance(watchdog_op.retry_policy, RetryPolicy)
    assert watchdog_op.retry_policy.max_retries == 1
    assert watchdog_op.retry_policy.delay == 15

    assert stack_health_watchdog.run_stack_health_watchdog(
        redis_client_factory=lambda: None
    ) == {"redis": "unavailable"}

    stored: dict[str, tuple[str, int]] = {}

    class _FakeRedis:
        def zcard(self, _key: str) -> int:
            return 7

        def ttl(self, _key: str) -> int:
            return 3600

        def exists(self, _key: str) -> int:
            return 1

        def set(self, key: str, value: str, ex: int) -> None:
            stored[key] = (value, ex)

    class _FakeRegimeStore:
        def __init__(self, _rc) -> None:
            pass

        def load_regime(self):
            return object()

    class _FakeBudgetStore:
        def __init__(self, _rc) -> None:
            pass

        def snapshot(self):
            return SimpleNamespace(total_used=50, daily_limit=1000)

    class _FakeNewsStore:
        def __init__(self, _rc) -> None:
            pass

        def load_feed_health(self):
            return {"Prime": "ok:1", "CBR": "err:timeout"}

    with patch.object(
        stack_health_watchdog,
        "run_stack_health_watchdog",
        return_value={"redis": "ok"},
    ) as mock_wd:
        futures_orchestration_defs.run_stack_health_watchdog_op(build_op_context())
        mock_wd.assert_called_once()

    snap = stack_health_watchdog.run_stack_health_watchdog(
        redis_client_factory=_FakeRedis,
        regime_store_cls=_FakeRegimeStore,
        budget_store_cls=_FakeBudgetStore,
        news_hub_store_cls=_FakeNewsStore,
        clusters_zset_key="news:clusters",
    )
    assert snap["redis"] == "ok"
    assert snap["feeds_ok"] == 1
    assert snap["feeds_total"] == 2
    assert json.loads(stored["stack:watchdog:latest"][0])["news_clusters"] == 7
    assert stored["stack:watchdog:latest"][1] == 7200

    # Ensure importing and running the watchdog op skips heavy phase6_audit import.
    probe = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; "
                "from unittest.mock import patch; "
                "from dagster import build_op_context; "
                "from tinvest_signal_engine import futures_orchestration_defs as f; "
                "from tinvest_signal_engine.services import stack_health_watchdog as w; "
                "assert 'tinvest_signal_engine.services.phase6_audit' not in sys.modules; "
                "patch.object(w, 'run_stack_health_watchdog', return_value={'redis': 'ok'}).start(); "
                "f.run_stack_health_watchdog_op(build_op_context()); "
                "assert 'tinvest_signal_engine.services.phase6_audit' not in sys.modules"
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert probe.returncode == 0, probe.stderr or probe.stdout
