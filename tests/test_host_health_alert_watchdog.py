from __future__ import annotations

from datetime import UTC, datetime
import importlib.util
from pathlib import Path
from types import SimpleNamespace
import sys

_SCRIPT_PATH = Path(__file__).resolve().parents[1] / "scripts" / "host_health_alert_watchdog.py"
_SPEC = importlib.util.spec_from_file_location("host_health_alert_watchdog", _SCRIPT_PATH)
assert _SPEC is not None and _SPEC.loader is not None
wd = importlib.util.module_from_spec(_SPEC)
sys.modules["host_health_alert_watchdog"] = wd
_SPEC.loader.exec_module(wd)


def test_single_tick_transient_failure_is_ignored_until_threshold() -> None:
    issue = wd.LevelIssue(key="container:delivery-worker", summary="status=exited, exit=1")

    state1, notes1 = wd.evaluate_and_transition(
        {}, [issue], [], now_ts=1000.0, host_label="isp-vm", consecutive_threshold=2
    )
    assert notes1 == []
    assert state1["streaks"] == {"container:delivery-worker": 1}
    assert state1["active_incidents"] == {}

    state2, notes2 = wd.evaluate_and_transition(
        state1, [issue], [], now_ts=1120.0, host_label="isp-vm", consecutive_threshold=2
    )
    assert len(notes2) == 1
    assert notes2[0].kind == "alert"
    assert "Проблема с сервисами" in notes2[0].text_html
    assert "container:delivery-worker" in state2["active_incidents"]


def test_reminder_cooldown_and_recovery_dm() -> None:
    issue = wd.LevelIssue(key="systemd:xray.service", summary="Юнит xray.service: failed/failed")
    s1, _ = wd.evaluate_and_transition({}, [issue], [], now_ts=0.0, host_label="hostvds")
    s2, n2 = wd.evaluate_and_transition(
        s1, [issue], [], now_ts=120.0, host_label="hostvds", reminder_seconds=7200
    )
    assert len(n2) == 1 and n2[0].kind == "alert"

    # Inside 2h reminder window -> no duplicate DM
    s3, n3 = wd.evaluate_and_transition(
        s2, [issue], [], now_ts=3600.0, host_label="hostvds", reminder_seconds=7200
    )
    assert n3 == []

    # After 2h reminder window -> reminder sent
    s4, n4 = wd.evaluate_and_transition(
        s3, [issue], [], now_ts=7400.0, host_label="hostvds", reminder_seconds=7200
    )
    assert len(n4) == 1 and n4[0].kind == "reminder"
    assert "Напоминание о проблеме" in n4[0].text_html

    # Recovery -> ✅ Восстановлено with duration
    s5, n5 = wd.evaluate_and_transition(
        s4, [], [], now_ts=7700.0, host_label="hostvds", reminder_seconds=7200
    )
    assert len(n5) == 1 and n5[0].kind == "recovery"
    assert "Восстановлено" in n5[0].text_html
    assert s5["active_incidents"] == {}


def test_crashloop_triggers_immediate_alert_and_starting_health_is_ignored(monkeypatch) -> None:
    outputs = [
        "/app-a\trunning\tstarting\t5\t0\n",
        "/app-a\trunning\thealthy\t7\t0\n",
    ]

    def fake_run(_cmd, **_kwargs):
        return SimpleNamespace(returncode=0, stdout=outputs.pop(0), stderr="")

    monkeypatch.setattr(wd, "_run_cmd", fake_run)

    # First check sees starting (healthy warmup) and establishes baseline RestartCount=5
    issues1, counts1 = wd.collect_docker_issues(["app-a"], {}, crashloop_delta=2)
    assert issues1 == []
    assert counts1 == {"app-a": 5}

    # Second check sees RestartCount jump by +2 -> immediate crashloop issue
    issues2, counts2 = wd.collect_docker_issues(["app-a"], counts1, crashloop_delta=2)
    assert len(issues2) == 1
    assert issues2[0].immediate is True
    assert "crash-loop" in issues2[0].summary
    assert counts2 == {"app-a": 7}

    state, notes = wd.evaluate_and_transition(
        {"initialized": True, "restart_counts": counts1},
        issues2,
        [],
        now_ts=500.0,
        host_label="isp-vm",
        consecutive_threshold=2,
    )
    assert len(notes) == 1
    assert notes[0].kind == "alert"
    assert "container:app-a:crashloop" in state["active_incidents"]


def test_initial_boot_seeds_events_silently_then_alerts_once_per_new_event() -> None:
    old_ev = wd.EventIssue(event_id="outbox_err:1", summary="HTTP 400 old")
    new_ev = wd.EventIssue(event_id="dagster_fail:abcd1234", summary="Dagster job RUN_FAILURE")

    # First boot seeds old_ev silently
    s1, n1 = wd.evaluate_and_transition({}, [], [old_ev], now_ts=100.0, host_label="isp-vm")
    assert s1["initialized"] is True
    assert n1 == []
    assert "outbox_err:1" in s1["seen_events"]

    # Subsequent tick with new_ev alerts once
    s2, n2 = wd.evaluate_and_transition(s1, [], [old_ev, new_ev], now_ts=220.0, host_label="isp-vm")
    assert len(n2) == 1 and n2[0].kind == "event"
    assert "dagster_fail:abcd1234" in n2[0].event_ids

    # Repeated tick does not re-alert
    _s3, n3 = wd.evaluate_and_transition(s2, [], [old_ev, new_ev], now_ts=340.0, host_label="isp-vm")
    assert n3 == []


def test_policy_drop_codes_and_secret_redaction() -> None:
    assert wd.is_policy_drop_error("notional_below_delivery_threshold") is True
    assert wd.is_policy_drop_error("pre_entry_outside_main_session") is True
    assert wd.is_policy_drop_error("shadow_manual_override") is True
    assert wd.is_policy_drop_error("delivery_http_400") is False
    assert wd.is_policy_drop_error("network_timeout") is False
    assert wd.is_policy_drop_error(None) is False

    redacted = wd.redact_secrets("https://api.telegram.org/bot123456:ABC_def-789/sendMessage")
    assert "123456" not in redacted
    assert "ABC_def-789" not in redacted
    assert "bot<REDACTED>" in redacted


def test_apply_delivery_failures_reverts_for_retry() -> None:
    ev = wd.EventIssue(event_id="outbox_err:42", summary="HTTP 500")
    prev = {"initialized": True, "active_incidents": {}, "seen_events": []}
    nxt, notes = wd.evaluate_and_transition(prev, [], [ev], now_ts=100.0, host_label="isp-vm")
    assert "outbox_err:42" in nxt["seen_events"]
    adjusted = wd.apply_delivery_failures(prev, nxt, notes)
    assert "outbox_err:42" not in adjusted["seen_events"]


def test_parse_dagster_run_failures_and_mid_session_msk() -> None:
    sample = (
        "2026-12-28 06:02:59 +0000 - dagster - ERROR - premarket_briefing_job - "
        "c46e3d3c-dd59-4139-8d6e-28a0568a7e00 - 134 - RUN_FAILURE - Execution failed\n"
    )
    events = wd.parse_dagster_run_failures(sample, "futures-universe-code-server-1")
    assert len(events) == 1
    assert events[0].event_id == "dagster_fail:c46e3d3c-dd59-4139-8d6e-28a0568a7e00"
    assert "premarket_briefing_job" in events[0].summary

    # Mon 11:00 MSK (08:00 UTC) -> mid-session
    assert wd.is_mid_session_msk(datetime(2026, 12, 28, 8, 0, tzinfo=UTC)) is True
    # Mon 09:00 MSK (06:00 UTC) -> before 10:30
    assert wd.is_mid_session_msk(datetime(2026, 12, 28, 6, 0, tzinfo=UTC)) is False
    # Sun 12:00 MSK (09:00 UTC) -> weekend
    assert wd.is_mid_session_msk(datetime(2026, 12, 27, 9, 0, tzinfo=UTC)) is False


def test_collect_resource_issues_load5_per_cpu(tmp_path) -> None:
    meminfo = tmp_path / "meminfo"
    meminfo.write_text("MemAvailable: 2048000 kB\n", encoding="utf-8")

    # Disabled when load5_max_per_cpu == 0.
    assert (
        wd.collect_resource_issues(
            disk_path=str(tmp_path),
            disk_max_pct=99.9,
            min_mem_available_mb=100.0,
            meminfo_path=str(meminfo),
            load5_max_per_cpu=0.0,
            loadavg_fn=lambda: (20.0, 20.0, 20.0),
            cpu_count_fn=lambda: 6,
        )
        == []
    )
    # Below threshold (14.9 < 15.0) -> no issue.
    assert (
        wd.collect_resource_issues(
            disk_path=str(tmp_path),
            disk_max_pct=99.9,
            min_mem_available_mb=100.0,
            meminfo_path=str(meminfo),
            load5_max_per_cpu=2.5,
            loadavg_fn=lambda: (16.0, 14.9, 12.0),
            cpu_count_fn=lambda: 6,
        )
        == []
    )
    # At/above threshold (15.2 >= 15.0) -> cpu:load_avg.
    issues = wd.collect_resource_issues(
        disk_path=str(tmp_path),
        disk_max_pct=99.9,
        min_mem_available_mb=100.0,
        meminfo_path=str(meminfo),
        load5_max_per_cpu=2.5,
        loadavg_fn=lambda: (16.3, 15.2, 14.1),
        cpu_count_fn=lambda: 6,
    )
    assert len(issues) == 1
    assert issues[0].key == "cpu:load_avg"
    assert "16.3/15.2/14.1" in issues[0].summary


def test_parse_detector_ingestor_and_outcome_logs() -> None:
    det_ok = (
        "WARNING Fast-forwarded stale partition marketdata.raw:0 (lag 95.1s > 90s)\n"
        "WARNING Futures curve cold-reset after processing rollback\n"
    )
    assert wd.parse_detector_log_issues(det_ok, window_minutes=15, ff_threshold=3, rollback_threshold=3) == []

    det_bad = (
        "WARNING Fast-forwarded stale partition marketdata.raw:0 (lag 95.1s > 90s)\n"
        "WARNING Fast-forwarded stale partition marketdata.raw:3 (lag 121.2s > 90s)\n"
        "WARNING Fast-forwarded stale partition marketdata.raw:0 (lag 103.8s > 90s)\n"
        "WARNING Futures curve cold-reset after processing rollback\n"
        "ERROR Could not rewind failed detector batch\n"
        "ERROR batch rewind failed\n"
    )
    det_issues = wd.parse_detector_log_issues(det_bad, window_minutes=15, ff_threshold=3, rollback_threshold=3)
    assert {i.key for i in det_issues} == {"pipeline:detector_fast_forward", "pipeline:detector_rollbacks"}
    ff_issue = next(i for i in det_issues if i.key == "pipeline:detector_fast_forward")
    assert "партиции 0,3" in ff_issue.summary
    assert "121.2 с" in ff_issue.summary

    # Single RST_STREAM traceback + 1 Starting raw ingestor counts as 1 reconnect (< 3).
    ing_single = (
        "ERROR Market data stream crashed; reconnecting in 5s\n"
        "details = \"Stream removed (RST_STREAM (Received RST_STREAM with error code 8))\"\n"
        "debug_error_string = \"CANCELLED:Stream removed (RST_STREAM)\"\n"
        "INFO Starting raw ingestor for 126 instruments\n"
    )
    assert (
        wd.parse_ingestor_log_issues(
            ing_single, window_minutes=15, reconnect_threshold=3, candle_flood_threshold=3000
        )
        == []
    )

    ing_bad = (
        "INFO Starting raw ingestor for 126 instruments\n"
        "ERROR Market data stream crashed; reconnecting in 5s\n"
        "INFO Starting raw ingestor for 126 instruments\n"
        "ERROR No market payload for 180s; forcing broker stream reconnect\n"
        "INFO Recovered 9009 minute candles from 2026-12-29T07:00:00+03:00\n"
    )
    ing_issues = wd.parse_ingestor_log_issues(
        ing_bad, window_minutes=15, reconnect_threshold=3, candle_flood_threshold=3000
    )
    assert {i.key for i in ing_issues} == {
        "pipeline:ingestor_reconnect_storm",
        "pipeline:ingestor_candle_flood",
    }
    storm = next(i for i in ing_issues if i.key == "pipeline:ingestor_reconnect_storm")
    assert "3 реконнектов" in storm.summary
    flood = next(i for i in ing_issues if i.key == "pipeline:ingestor_candle_flood")
    assert flood.immediate is True
    assert "9009" in flood.summary

    ing_ok = (
        "INFO Starting raw ingestor for 126 instruments\n"
        "INFO Recovered 769 minute candles from 2026-12-29T10:11:00+03:00\n"
    )
    assert (
        wd.parse_ingestor_log_issues(
            ing_ok, window_minutes=15, reconnect_threshold=3, candle_flood_threshold=3000
        )
        == []
    )

    out_ok = "EVIDENCE_VERSION_UNAVAILABLE\n" * 10
    assert wd.parse_outcome_worker_log_issues(out_ok, window_minutes=15, ev_unavail_threshold=50) == []
    out_bad = "EVIDENCE_VERSION_UNAVAILABLE\n" * 52
    out_issues = wd.parse_outcome_worker_log_issues(out_bad, window_minutes=15, ev_unavail_threshold=50)
    assert len(out_issues) == 1
    assert out_issues[0].key == "pipeline:outcome_evidence_unavailable"
    assert "52" in out_issues[0].summary


def test_collect_isp_pipeline_issues_parses_pgsize_obsbk_and_outq(monkeypatch) -> None:
    stdout_bad = (
        "STUCK\t0\t\t\t\n"
        "PGSIZE\tprocessed_events\t5746.0\t3095.0\t\n"
        "PGSIZE\tdetector_observation_outbox\t2610.5\t300.0\t\n"
        "OBSBK\t1500\t\t\t\n"
        "OUTQ\t90\t30\t120\t\n"
    )
    stdout_ok = (
        "STUCK\t0\t\t\t\n"
        "PGSIZE\tprocessed_events\t4390.0\t1739.0\t\n"
        "PGSIZE\tdetector_observation_outbox\t1822.0\t265.0\t\n"
        "OBSBK\t10\t\t\t\n"
        "OUTQ\t0\t0\t79\t\n"
    )
    outputs = [stdout_bad, stdout_ok]
    seen_sql: list[str] = []

    def fake_run(cmd, **kwargs):
        if cmd[:3] == ["docker", "exec", "-i"]:
            seen_sql.append(str(kwargs.get("input_text") or ""))
            return SimpleNamespace(returncode=0, stdout=outputs.pop(0), stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(wd, "_run_cmd", fake_run)
    cfg = {"postgres_container": "pg-1"}
    now = datetime(2026, 12, 29, 8, 0, tzinfo=UTC)

    bad_issues, _ = wd.collect_isp_pipeline_issues(cfg, now)
    assert {i.key for i in bad_issues} == {
        "pipeline:pg_processed_events_bloat",
        "pipeline:pg_observation_outbox_bloat",
        "pipeline:observation_outbox_backlog",
        "pipeline:outcome_queue_backlog",
    }
    outq_issue = next(i for i in bad_issues if i.key == "pipeline:outcome_queue_backlog")
    assert "просрочено >30 мин: 90" in outq_issue.summary
    assert "всего к обработке: 120" in outq_issue.summary
    assert "interval '30 minutes'" in seen_sql[0]

    ok_issues, _ = wd.collect_isp_pipeline_issues(cfg, now)
    assert ok_issues == []


def test_evaluate_and_transition_records_bounded_recent_events_without_changing_telegram_text() -> None:
    base_state = {
        "initialized": True,
        "streaks": {},
        "active_incidents": {},
        "seen_events": [],
        "recent_events": [
            {"event_id": f"old-{i}", "summary": f"old summary {i}", "detected_at": float(i)}
            for i in range(29)
        ],
    }
    events = [
        wd.EventIssue(event_id="ev-new-1", summary="Сбой outbox #1"),
        wd.EventIssue(event_id="ev-new-2", summary="Сбой outbox #2"),
    ]
    next_state, notes = wd.evaluate_and_transition(
        base_state,
        [],
        events,
        now_ts=1000.0,
        host_label="invest_signals · isp-vm",
    )
    assert len(notes) == 1
    assert notes[0].kind == "event"
    assert notes[0].text_html == (
        "⚠️ <b>[invest_signals · isp-vm] Сбой доставки/задачи</b>\n"
        "• Сбой outbox #1\n• Сбой outbox #2"
    )
    assert "чат" not in notes[0].text_html.lower()
    recent = next_state["recent_events"]
    assert len(recent) == 30
    assert recent[-2] == {"event_id": "ev-new-1", "summary": "Сбой outbox #1", "detected_at": 1000.0}
    assert recent[-1] == {"event_id": "ev-new-2", "summary": "Сбой outbox #2", "detected_at": 1000.0}
