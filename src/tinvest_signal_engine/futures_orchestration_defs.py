"""Dedicated Dagster code location for the nightly futures-universe refresh."""

from __future__ import annotations

import os
from datetime import UTC

from dagster import (
    DefaultScheduleStatus,
    Definitions,
    Field,
    RetryPolicy,
    ScheduleDefinition,
    in_process_executor,
    job,
    op,
)

from tinvest_signal_engine.services.daily_positions import (
    run_once as collect_daily_positions,
)
from tinvest_signal_engine.services.futures_universe_refresh import run_once
from tinvest_signal_engine.services.ruble_positions import (
    run_once as collect_ruble_positions,
)

DEFAULT_FUTURES_REFRESH_CRON = "15 10 * * 1-5"


@op(
    name="refresh_liquid_futures_universe",
    tags={"component": "futures-universe"},
    retry_policy=RetryPolicy(max_retries=2, delay=30),
)
def refresh_liquid_futures_universe_op(context) -> None:
    receipt = run_once()
    context.log.info(
        "Futures universe refreshed changed=%s contracts=%s",
        receipt.changed,
        ", ".join(
            f"{item.alias}={item.ticker}@{item.expiration_at.date()}"
            for item in receipt.resolved
        ),
    )


@job(name="refresh_liquid_futures_universe_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "300"})
def refresh_liquid_futures_universe_job() -> None:
    refresh_liquid_futures_universe_op()


nightly_futures_universe_schedule = ScheduleDefinition(
    name="nightly_liquid_futures_universe_refresh",
    job=refresh_liquid_futures_universe_job,
    cron_schedule=(
        (os.getenv("DAGSTER_FUTURES_REFRESH_CRON") or "").strip()
        or DEFAULT_FUTURES_REFRESH_CRON
    ),
    execution_timezone=(
        (os.getenv("DAGSTER_FUTURES_REFRESH_TIMEZONE") or "").strip()
        or "Europe/Moscow"
    ),
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(name="collect_shfe_daily_positions", tags={"component": "daily-positions"},
    retry_policy=RetryPolicy(max_retries=2, delay=60))
def collect_shfe_daily_positions_op(context) -> None:
    from tinvest_signal_engine.domain.reliable_processing import EventReplayConflict

    try:
        receipt = collect_daily_positions()
    except EventReplayConflict as error:
        context.log.warning(
            "SHFE daily positions already queued for this day with updated source content; skipping duplicate publish: %s",
            error,
        )
        return
    context.log.info("SHFE daily positions: %s, %s vs %s",
                     receipt.status, receipt.trading_day, receipt.previous_day)


@job(name="shfe_daily_positions_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "300"})
def shfe_daily_positions_job() -> None:
    collect_shfe_daily_positions_op()


shfe_daily_positions_schedule = ScheduleDefinition(
    name="shfe_daily_positions", job=shfe_daily_positions_job,
    cron_schedule="0 13,15 * * 1-5", execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


def _is_moex_non_trading_day(now_utc=None) -> bool:
    """Return True on MOEX weekends or official Russian exchange holidays (MSK)."""
    from datetime import datetime as _dt
    from datetime import timedelta as _td

    from tinvest_signal_engine.domain.market_regime import is_moex_holiday

    dt = now_utc or _dt.now(tz=UTC)
    msk_date = (dt + _td(hours=3)).date()
    return msk_date.weekday() >= 5 or is_moex_holiday(msk_date)


@op(name="collect_ruble_daily_positions", tags={"component": "ruble-positions"},
    retry_policy=RetryPolicy(max_retries=3, delay=120))
def collect_ruble_daily_positions_op(context):
    from tinvest_signal_engine.domain.reliable_processing import EventReplayConflict

    try:
        receipt = collect_ruble_positions()
    except EventReplayConflict as error:
        context.log.warning(
            "Ruble daily positions already queued for this day with updated source content; skipping duplicate publish: %s",
            error,
        )
        return
    context.log.info("Ruble positions: %s, pairs=%s, unavailable=%s", receipt.status, receipt.pairs, receipt.unavailable_pairs)
    try:
        from tinvest_signal_engine.services.forts_positioning_service import (
            refresh_forts_positioning_once,
        )

        f_snap = refresh_forts_positioning_once()
        if f_snap is not None:
            context.log.info(
                "Refreshed RU FORTS positioning: trade_date=%s items=%d",
                f_snap.trade_date,
                len(f_snap.items),
            )
    except Exception as exc:
        context.log.warning("RU FORTS positioning refresh skipped: %s", exc)
    if receipt.unavailable_pairs:
        if _is_moex_non_trading_day():
            context.log.info(
                "Ruble positions unavailable on MOEX weekend/holiday (%s); skipping retry",
                receipt.unavailable_pairs,
            )
            return
        raise RuntimeError("Some ruble reports are unavailable; retrying without resending saved reports")


@job(name="ruble_daily_positions_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "600"})
def ruble_daily_positions_job():
    collect_ruble_daily_positions_op()


ruble_daily_positions_schedule = ScheduleDefinition(
    name="ruble_daily_positions", job=ruble_daily_positions_job,
    cron_schedule="30 8,10 * * 1-5", execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="generate_premarket_briefing",
    tags={"component": "premarket-briefing"},
    retry_policy=RetryPolicy(max_retries=2, delay=60),
)
def generate_premarket_briefing_op(context) -> None:
    from tinvest_signal_engine.services.premarket_briefing_worker import (
        run_premarket_briefing,
    )

    html = run_premarket_briefing(send=True)
    context.log.info("Premarket briefing generated and sent: %s characters", len(html or ""))


@job(name="premarket_briefing_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "300"})
def premarket_briefing_job() -> None:
    generate_premarket_briefing_op()


premarket_briefing_schedule = ScheduleDefinition(
    name="premarket_briefing",
    job=premarket_briefing_job,
    cron_schedule="0 9 * * 1-5",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="publish_channel_performance_dashboard",
    tags={"component": "channel-performance"},
    retry_policy=RetryPolicy(max_retries=2, delay=60),
)
def publish_channel_performance_dashboard_op(context) -> None:
    from tinvest_signal_engine.services.channel_performance import (
        run_once as run_channel_performance,
    )

    report = run_channel_performance(dry_run=False)
    context.log.info(
        "Channel performance dashboard: evaluated=%s positive=%s total_return_pct=%.2f",
        report.total_evaluated,
        report.positive_count,
        report.total_return_pct,
    )


@job(name="channel_performance_dashboard_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "300"})
def channel_performance_dashboard_job() -> None:
    publish_channel_performance_dashboard_op()


channel_performance_dashboard_schedule = ScheduleDefinition(
    name="channel_performance_dashboard",
    job=channel_performance_dashboard_job,
    cron_schedule="0 12 * * 6",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="publish_daily_channel_performance_dashboard",
    tags={"component": "channel-performance"},
    retry_policy=RetryPolicy(max_retries=2, delay=60),
)
def publish_daily_channel_performance_dashboard_op(context) -> None:
    from tinvest_signal_engine.services.channel_performance import (
        run_once as run_channel_performance,
    )

    report = run_channel_performance(dry_run=False, today_only=True)
    context.log.info(
        "Daily channel performance dashboard: evaluated=%s positive=%s total_return_pct=%.2f",
        report.total_evaluated,
        report.positive_count,
        report.total_return_pct,
    )


@job(
    name="daily_channel_performance_dashboard_job",
    executor_def=in_process_executor,
    tags={"dagster/max_runtime": "600"},
)
def daily_channel_performance_dashboard_job() -> None:
    publish_daily_channel_performance_dashboard_op()


daily_channel_performance_dashboard_schedule = ScheduleDefinition(
    name="daily_channel_performance_dashboard",
    job=daily_channel_performance_dashboard_job,
    cron_schedule="0 23 * * *",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="run_db_hygiene",
    tags={"component": "db-hygiene"},
)
def run_db_hygiene_op(context) -> None:
    from tinvest_signal_engine.services.db_hygiene import run_once as run_db_hygiene

    report = run_db_hygiene()
    log_fn = context.log.warning if report.budget_exhausted else context.log.info
    log_fn(
        "DB hygiene: obs=%s events=%s deliveries=%s budget_exhausted=%s vacuumed=%s",
        report.purged_observations,
        report.purged_processed_events,
        report.purged_deliveries,
        report.budget_exhausted,
        ",".join(report.vacuumed_tables),
    )


@job(name="db_hygiene_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "600"})
def db_hygiene_job() -> None:
    run_db_hygiene_op()


db_hygiene_schedule = ScheduleDefinition(
    name="db_hygiene",
    job=db_hygiene_job,
    cron_schedule="15 2 * * *",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="post_open_intraday_check",
    tags={"component": "intraday-pulse"},
    retry_policy=RetryPolicy(max_retries=1, delay=30),
)
def post_open_intraday_check_op(context) -> None:
    from tinvest_signal_engine.services.intraday_pulse_check import run_intraday_check

    sent = run_intraday_check(label="Структура открытия · 10:15 МСК", slot="post_open", send=True)
    context.log.info("Post-open check sent=%s", sent is not None)


@job(name="post_open_check_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "180"})
def post_open_check_job() -> None:
    post_open_intraday_check_op()


post_open_check_schedule = ScheduleDefinition(
    name="post_open_check",
    job=post_open_check_job,
    cron_schedule="15 10 * * 1-5",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.STOPPED,
)


@op(
    name="pre_us_intraday_check",
    tags={"component": "intraday-pulse"},
    retry_policy=RetryPolicy(max_retries=1, delay=30),
)
def pre_us_intraday_check_op(context) -> None:
    from tinvest_signal_engine.services.intraday_pulse_check import run_intraday_check

    sent = run_intraday_check(label="Перед открытием США · 16:15 МСК", slot="pre_us", send=True)
    context.log.info("Pre-US check sent=%s", sent is not None)


@job(name="pre_us_check_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "180"})
def pre_us_check_job() -> None:
    pre_us_intraday_check_op()


pre_us_check_schedule = ScheduleDefinition(
    name="pre_us_check",
    job=pre_us_check_job,
    cron_schedule="15 16 * * 1-5",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="run_shadow_promotion_audit",
    tags={"component": "shadow-lab"},
    retry_policy=RetryPolicy(max_retries=1, delay=60),
)
def run_shadow_promotion_audit_op(context) -> None:
    from tinvest_signal_engine.services.phase6_audit import (
        run_autonomous_shadow_lifecycle_cycle,
    )

    result = run_autonomous_shadow_lifecycle_cycle(send_notifications=True)
    warm_counts: dict[int, int] = {}
    try:
        from tinvest_signal_engine.services.visual_card_service import (
            prewarm_channel_perf_caches,
        )

        warm_counts = prewarm_channel_perf_caches(windows=(30, 14, 7))
    except Exception as exc:
        context.log.warning("Channel perf SWR prewarm failed (non-fatal): %s", exc)
    context.log.info(
        "Autonomous Shadow Lab cycle done: %s perf_prewarm=%s",
        result,
        warm_counts,
    )


@job(name="shadow_promotion_audit_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "300"})
def shadow_promotion_audit_job() -> None:
    run_shadow_promotion_audit_op()


shadow_promotion_audit_schedule = ScheduleDefinition(
    name="shadow_promotion_audit",
    job=shadow_promotion_audit_job,
    cron_schedule="55 23 * * *",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="refresh_pattern_stats",
    tags={"component": "shadow-lab"},
    retry_policy=RetryPolicy(max_retries=1, delay=30),
)
def refresh_pattern_stats_op(context) -> None:
    import gc

    from tinvest_signal_engine.services.phase6_audit import (
        refresh_pattern_confidence_stats,
    )

    stats = refresh_pattern_confidence_stats(days=14)
    context.log.info("Refreshed intraday/anomaly/shadow pattern stats: %s types", len(stats or {}))
    try:
        from tinvest_signal_engine.services.swing_lab_service import (
            refresh_swing_winrate_stats,
        )

        sw_stats = refresh_swing_winrate_stats(days=730)
        context.log.info("Refreshed swing win-rate stats: %s keys", len(sw_stats or {}))
    except Exception as exc:
        context.log.warning("Swing win-rate refresh skipped: %s", exc)
    finally:
        gc.collect()
    try:
        from tinvest_signal_engine.services.visual_card_service import (
            prewarm_channel_perf_caches,
        )

        prewarm_counts = prewarm_channel_perf_caches(windows=(30, 14, 7))
        context.log.info("Prewarmed channel performance caches: %s", prewarm_counts)
    except Exception as exc:
        context.log.warning("Channel performance cache prewarm skipped: %s", exc)
    finally:
        gc.collect()


@job(name="refresh_pattern_stats_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "600"})
def refresh_pattern_stats_job() -> None:
    refresh_pattern_stats_op()


refresh_pattern_stats_schedule = ScheduleDefinition(
    name="refresh_pattern_stats_4h",
    job=refresh_pattern_stats_job,
    cron_schedule="10 */2 * * *",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="run_stack_health_watchdog",
    tags={"component": "watchdog"},
    retry_policy=RetryPolicy(max_retries=1, delay=15),
)
def run_stack_health_watchdog_op(context) -> None:
    from tinvest_signal_engine.services.stack_health_watchdog import (
        run_stack_health_watchdog,
    )

    snap = run_stack_health_watchdog()
    context.log.info("Watchdog: %s", snap)


@job(name="stack_health_watchdog_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "120"})
def stack_health_watchdog_job() -> None:
    run_stack_health_watchdog_op()


stack_health_watchdog_schedule = ScheduleDefinition(
    name="stack_health_watchdog",
    job=stack_health_watchdog_job,
    cron_schedule="*/30 * * * *",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="publish_evening_recap",
    tags={"component": "evening-recap"},
    retry_policy=RetryPolicy(max_retries=2, delay=60),
)
def publish_evening_recap_op(context) -> None:
    from tinvest_signal_engine.services.evening_recap_worker import run_evening_recap

    caption = run_evening_recap(send=True)
    context.log.info("Evening recap sent: %s chars", len(caption or ""))


@job(name="evening_recap_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "180"})
def evening_recap_job() -> None:
    publish_evening_recap_op()


evening_recap_schedule = ScheduleDefinition(
    name="evening_recap",
    job=evening_recap_job,
    cron_schedule="55 18 * * 1-5",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="send_personal_morning_briefings",
    tags={"component": "portfolio-guardian"},
    retry_policy=RetryPolicy(max_retries=1, delay=60),
)
def send_personal_morning_briefings_op(context) -> None:
    from tinvest_signal_engine.services.portfolio_guardian_worker import (
        send_all_personal_morning_briefings,
    )

    sent = send_all_personal_morning_briefings(send=True)
    context.log.info("Personal morning briefings sent: %d", sent)


@job(name="personal_morning_briefing_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "180"})
def personal_morning_briefing_job() -> None:
    send_personal_morning_briefings_op()


personal_morning_briefing_schedule = ScheduleDefinition(
    name="personal_morning_briefing",
    job=personal_morning_briefing_job,
    cron_schedule="40 9 * * 1-5",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="send_weekly_broker_trade_reviews",
    tags={"component": "portfolio-guardian"},
    retry_policy=RetryPolicy(max_retries=1, delay=60),
)
def send_weekly_broker_trade_reviews_op(context) -> None:
    from tinvest_signal_engine.services.portfolio_guardian_worker import (
        send_all_weekly_broker_reviews,
    )

    sent = send_all_weekly_broker_reviews(send=True)
    context.log.info("Weekly broker trade reviews sent: %d", sent)


@job(name="weekly_broker_trade_review_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "180"})
def weekly_broker_trade_review_job() -> None:
    send_weekly_broker_trade_reviews_op()


weekly_broker_trade_review_schedule = ScheduleDefinition(
    name="weekly_broker_trade_review",
    job=weekly_broker_trade_review_job,
    cron_schedule="0 11 * * 0",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="publish_preopen_gap_predictor",
    tags={"component": "preopen-gaps"},
    retry_policy=RetryPolicy(max_retries=1, delay=60),
)
def publish_preopen_gap_predictor_op(context) -> None:
    from tinvest_signal_engine.services.preopen_gap_service import (
        run_preopen_gap_briefing,
    )

    msg = run_preopen_gap_briefing(send=True)
    context.log.info("Pre-open gap predictor finished: %s chars", len(msg or ""))


@job(name="preopen_gap_predictor_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "180"})
def preopen_gap_predictor_job() -> None:
    publish_preopen_gap_predictor_op()


preopen_gap_predictor_schedule = ScheduleDefinition(
    name="preopen_gap_predictor",
    job=preopen_gap_predictor_job,
    cron_schedule="45 6 * * 1-5",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="publish_morning_plan",
    tags={"component": "morning-plan"},
    retry_policy=RetryPolicy(max_retries=1, delay=60),
)
def publish_morning_plan_op(context) -> None:
    from tinvest_signal_engine.services.preopen_gap_service import (
        run_morning_plan_briefing,
    )

    msg = run_morning_plan_briefing(send=True)
    context.log.info("Morning plan briefing finished: %s chars", len(msg or ""))


@job(name="morning_plan_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "120"})
def morning_plan_job() -> None:
    publish_morning_plan_op()


morning_plan_schedule = ScheduleDefinition(
    name="morning_plan",
    job=morning_plan_job,
    cron_schedule="45 9 * * 1-5",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="launch_weekend_impulse_quiz",
    tags={"component": "weekend-quiz"},
    retry_policy=RetryPolicy(max_retries=1, delay=60),
)
def launch_weekend_impulse_quiz_op(context) -> None:
    from tinvest_signal_engine.services.weekend_quiz_service import (
        run_scheduled_weekend_quiz,
    )

    run_scheduled_weekend_quiz(send=True)
    context.log.info("Weekend impulse quiz launched")


@job(name="weekend_impulse_quiz_job", executor_def=in_process_executor, tags={"dagster/max_runtime": "120"})
def weekend_impulse_quiz_job() -> None:
    launch_weekend_impulse_quiz_op()


weekend_impulse_quiz_schedule = ScheduleDefinition(
    name="weekend_impulse_quiz",
    job=weekend_impulse_quiz_job,
    cron_schedule="0 12 * * 6,0",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="nightly_detector_reload_op",
    tags={"component": "detector-reload"},
    config_schema={"force": Field(bool, default_value=False, is_required=False)},
    retry_policy=RetryPolicy(max_retries=1, delay=30),
)
def nightly_detector_reload_op(context) -> None:
    from tinvest_signal_engine.services.detector_reload_service import (
        request_detector_reload,
    )

    force = bool(context.op_config.get("force", False))
    result = request_detector_reload(reason="nightly_schedule", force=force)
    context.log.info("Nightly detector reload result: %s", result)
    try:
        from tinvest_signal_engine.adapters.tinvest_shortable import (
            ensure_tinvest_shortable_snapshot,
        )
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        snap = ensure_tinvest_shortable_snapshot(build_redis_client(), force_refresh=True)
        if snap is not None:
            context.log.info(
                "Refreshed T-Invest TQBR shortability cache: shortable=%d unshortable=%d",
                len(snap.shortable_tickers),
                len(snap.unshortable_tickers),
            )
        else:
            context.log.warning("T-Invest TQBR shortability refresh returned no data")
    except Exception as exc:
        context.log.warning("T-Invest TQBR shortability refresh failed: %s", exc)


@job(
    name="nightly_detector_reload_job",
    executor_def=in_process_executor,
    tags={"dagster/max_runtime": "180"},
)
def nightly_detector_reload_job() -> None:
    nightly_detector_reload_op()


nightly_detector_reload_schedule = ScheduleDefinition(
    name="nightly_detector_reload",
    job=nightly_detector_reload_job,
    cron_schedule="0 2 * * *",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="swing_scanner_op",
    tags={"component": "swing-scanner"},
    retry_policy=RetryPolicy(max_retries=1, delay=60),
)
def swing_scanner_op(context) -> None:
    from tinvest_signal_engine.services.swing_scanner_service import run_swing_scan_once

    result = run_swing_scan_once(send=True)
    context.log.info("Swing scanner finished: %s", result)


@op(
    name="swing_weekend_crypto_op",
    tags={"component": "swing-scanner"},
    retry_policy=RetryPolicy(max_retries=1, delay=60),
)
def swing_weekend_crypto_op(context) -> None:
    from tinvest_signal_engine.services.swing_scanner_service import run_swing_scan_once

    result = run_swing_scan_once(send=True, weekend_crypto_only=True)
    context.log.info("Weekend crypto swing scanner finished: %s", result)


@job(
    name="swing_scanner_job",
    executor_def=in_process_executor,
    tags={"dagster/max_runtime": "300"},
)
def swing_scanner_job() -> None:
    swing_scanner_op()


@job(
    name="swing_weekend_crypto_job",
    executor_def=in_process_executor,
    tags={"dagster/max_runtime": "180"},
)
def swing_weekend_crypto_job() -> None:
    swing_weekend_crypto_op()


swing_scanner_schedule = ScheduleDefinition(
    name="swing_scanner",
    job=swing_scanner_job,
    cron_schedule="15 10,14,19,23 * * 1-5",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)

swing_weekend_crypto_schedule = ScheduleDefinition(
    name="swing_weekend_crypto",
    job=swing_weekend_crypto_job,
    cron_schedule="0 12 * * 6,0",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="swing_lab_lifecycle_op",
    tags={"component": "swing-lab"},
    retry_policy=RetryPolicy(max_retries=1, delay=60),
)
def swing_lab_lifecycle_op(context) -> None:
    from tinvest_signal_engine.services.swing_lab_service import (
        run_autonomous_swing_lifecycle_cycle,
    )

    result = run_autonomous_swing_lifecycle_cycle(send_notifications=True)
    context.log.info("Swing Lab lifecycle cycle finished: %s", result)


@job(
    name="swing_lab_lifecycle_job",
    executor_def=in_process_executor,
    tags={"dagster/max_runtime": "600"},
)
def swing_lab_lifecycle_job() -> None:
    swing_lab_lifecycle_op()


swing_lab_lifecycle_schedule = ScheduleDefinition(
    name="swing_lab_lifecycle",
    job=swing_lab_lifecycle_job,
    cron_schedule="40 23 * * *",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="publish_swing_weekly_dashboard",
    tags={"component": "swing-dashboard"},
    retry_policy=RetryPolicy(max_retries=2, delay=60),
)
def publish_swing_weekly_dashboard_op(context) -> None:
    from tinvest_signal_engine.services.swing_dashboard_service import (
        run_swing_weekly_dashboard,
    )

    report = run_swing_weekly_dashboard(dry_run=False)
    context.log.info(
        "SWING weekly dashboard: total=%s closed=%s open=%s realized=%.2f mtm=%.2f",
        report.total_count,
        report.closed_count,
        report.open_count,
        report.realized_return_pct,
        report.open_mtm_total_pct,
    )


@job(
    name="swing_weekly_dashboard_job",
    executor_def=in_process_executor,
    tags={"dagster/max_runtime": "300"},
)
def swing_weekly_dashboard_job() -> None:
    publish_swing_weekly_dashboard_op()


swing_weekly_dashboard_schedule = ScheduleDefinition(
    name="swing_weekly_dashboard",
    job=swing_weekly_dashboard_job,
    cron_schedule="0 23 * * 5",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


@op(
    name="forts_positioning_daily_op",
    tags={"component": "forts-positioning"},
    retry_policy=RetryPolicy(max_retries=2, delay=120),
)
def forts_positioning_daily_op(context) -> None:
    from tinvest_signal_engine.services.forts_positioning_service import (
        publish_morning_forts_positioning_digest,
    )

    result = publish_morning_forts_positioning_digest(send=True)
    context.log.info("MOEX FORTS positioning digest result: %s", result)


@job(
    name="forts_positioning_daily_job",
    executor_def=in_process_executor,
    tags={"dagster/max_runtime": "240"},
)
def forts_positioning_daily_job() -> None:
    forts_positioning_daily_op()


forts_positioning_daily_schedule = ScheduleDefinition(
    name="forts_positioning_daily",
    job=forts_positioning_daily_job,
    cron_schedule="40 8 * * 1-5",
    execution_timezone="Europe/Moscow",
    default_status=DefaultScheduleStatus.RUNNING,
)


defs = Definitions(
    jobs=[
        refresh_liquid_futures_universe_job,
        shfe_daily_positions_job,
        ruble_daily_positions_job,
        forts_positioning_daily_job,
        premarket_briefing_job,
        evening_recap_job,
        channel_performance_dashboard_job,
        daily_channel_performance_dashboard_job,
        db_hygiene_job,
        post_open_check_job,
        pre_us_check_job,
        shadow_promotion_audit_job,
        refresh_pattern_stats_job,
        stack_health_watchdog_job,
        personal_morning_briefing_job,
        weekly_broker_trade_review_job,
        preopen_gap_predictor_job,
        morning_plan_job,
        weekend_impulse_quiz_job,
        nightly_detector_reload_job,
        swing_scanner_job,
        swing_weekend_crypto_job,
        swing_lab_lifecycle_job,
        swing_weekly_dashboard_job,
    ],
    schedules=[
        nightly_futures_universe_schedule,
        shfe_daily_positions_schedule,
        ruble_daily_positions_schedule,
        forts_positioning_daily_schedule,
        premarket_briefing_schedule,
        evening_recap_schedule,
        channel_performance_dashboard_schedule,
        daily_channel_performance_dashboard_schedule,
        db_hygiene_schedule,
        post_open_check_schedule,
        pre_us_check_schedule,
        shadow_promotion_audit_schedule,
        refresh_pattern_stats_schedule,
        stack_health_watchdog_schedule,
        personal_morning_briefing_schedule,
        weekly_broker_trade_review_schedule,
        preopen_gap_predictor_schedule,
        morning_plan_schedule,
        weekend_impulse_quiz_schedule,
        nightly_detector_reload_schedule,
        swing_scanner_schedule,
        swing_weekend_crypto_schedule,
        swing_lab_lifecycle_schedule,
        swing_weekly_dashboard_schedule,
    ],
)
