"""Tests for the nightly detector-1 reload service and Dagster schedule."""

from __future__ import annotations

import json
import os
import threading
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from tinvest_signal_engine.services.detector_reload_service import (
    _parse_iso_ts,
    is_night_maintenance_window_msk,
    latest_code_mtime,
    request_detector_reload,
)

if TYPE_CHECKING:
    from pathlib import Path


@pytest.mark.parametrize(
    ("utc_dt", "expected"),
    [
        # 00:59 MSK -> outside
        (datetime(2026, 12, 21, 21, 59, tzinfo=UTC), False),
        # 01:00 MSK -> inside
        (datetime(2026, 12, 21, 22, 0, tzinfo=UTC), True),
        # 02:00 MSK -> inside
        (datetime(2026, 12, 21, 23, 0, tzinfo=UTC), True),
        # 06:59 MSK -> inside
        (datetime(2026, 12, 22, 3, 59, tzinfo=UTC), True),
        # 07:00 MSK -> outside
        (datetime(2026, 12, 22, 4, 0, tzinfo=UTC), False),
        # 14:30 MSK -> outside
        (datetime(2026, 12, 22, 11, 30, tzinfo=UTC), False),
    ],
)
def test_is_night_maintenance_window_msk(utc_dt: datetime, *, expected: bool) -> None:
    assert is_night_maintenance_window_msk(utc_dt) is expected


def test_parse_iso_ts_handles_nanoseconds_and_z() -> None:
    ts = _parse_iso_ts("2026-12-21T05:38:15.218826027Z")
    assert ts is not None
    expected = datetime(2026, 12, 21, 5, 38, 15, 218826, tzinfo=UTC).timestamp()
    assert abs(ts - expected) < 1e-3
    assert _parse_iso_ts("") is None
    assert _parse_iso_ts("not-a-timestamp") is None
    assert _parse_iso_ts(None) is None


def test_request_detector_reload_skips_trading_hours(tmp_path: Path) -> None:
    req_path = tmp_path / "req.json"
    stat_path = tmp_path / "status.json"
    day_utc = datetime(2026, 12, 21, 11, 0, tzinfo=UTC)  # 14:00 MSK

    result = request_detector_reload(
        reason="unit_test",
        now_utc=day_utc,
        request_path=req_path,
        status_path=stat_path,
        code_root=tmp_path,
    )

    assert result["ok"] is True
    assert result["status"] == "skipped_trading_hours"
    assert result["restarted"] is False
    assert req_path.exists() is False


def test_request_detector_reload_up_to_date(tmp_path: Path) -> None:
    code_root = tmp_path / "pkg"
    code_root.mkdir()
    py_file = code_root / "mod.py"
    py_file.write_text("x = 1\n", encoding="utf-8")
    started_dt = datetime(2026, 12, 21, 5, 38, 15, tzinfo=UTC)
    older_ts = started_dt.timestamp() - 60.0
    os.utime(py_file, (older_ts, older_ts))

    req_path = tmp_path / "req.json"
    stat_path = tmp_path / "status.json"
    stat_path.write_text(
        json.dumps({"ok": True, "detector_started_at": "2026-12-21T05:38:15.218826027Z"}),
        encoding="utf-8",
    )
    night_utc = datetime(2026, 12, 21, 23, 0, tzinfo=UTC)  # 02:00 MSK

    result = request_detector_reload(
        now_utc=night_utc,
        request_path=req_path,
        status_path=stat_path,
        code_root=code_root,
    )

    assert result["ok"] is True
    assert result["status"] == "up_to_date"
    assert result["restarted"] is False
    assert req_path.exists() is False


def test_latest_code_mtime_ignores_pycache(tmp_path: Path) -> None:
    src_file = tmp_path / "real.py"
    src_file.write_text("a = 1\n", encoding="utf-8")
    cache_dir = tmp_path / "__pycache__"
    cache_dir.mkdir()
    cache_file = cache_dir / "fake.py"
    cache_file.write_text("b = 2\n", encoding="utf-8")
    os.utime(src_file, (1000.0, 1000.0))
    os.utime(cache_file, (9999.0, 9999.0))

    assert latest_code_mtime(tmp_path) == 1000.0


def test_request_detector_reload_handshake_success(tmp_path: Path) -> None:
    code_root = tmp_path / "pkg"
    code_root.mkdir()
    py_file = code_root / "mod.py"
    py_file.write_text("x = 2\n", encoding="utf-8")
    newer_ts = datetime(2026, 12, 21, 10, 0, 0, tzinfo=UTC).timestamp()
    os.utime(py_file, (newer_ts, newer_ts))

    req_path = tmp_path / "req.json"
    stat_path = tmp_path / "status.json"
    stat_path.write_text(
        json.dumps({"ok": True, "detector_started_at": "2026-12-21T05:38:15.218826027Z"}),
        encoding="utf-8",
    )
    night_utc = datetime(2026, 12, 21, 23, 0, tzinfo=UTC)

    def _responder() -> None:
        for _ in range(50):
            if req_path.exists():
                req = json.loads(req_path.read_text(encoding="utf-8"))
                stat_path.write_text(
                    json.dumps(
                        {
                            "ok": True,
                            "status": "restarted",
                            "request_id": req["request_id"],
                            "detector_started_at": "2026-12-21T23:00:05.000000000Z",
                        }
                    ),
                    encoding="utf-8",
                )
                return
            time.sleep(0.02)

    worker = threading.Thread(target=_responder, daemon=True)
    worker.start()

    result = request_detector_reload(
        now_utc=night_utc,
        wait_seconds=5.0,
        poll_interval=0.05,
        request_path=req_path,
        status_path=stat_path,
        code_root=code_root,
    )
    worker.join(timeout=2.0)

    assert result["ok"] is True
    assert result["status"] == "restarted"
    assert result["restarted"] is True
    assert result["detector_started_at"] == "2026-12-21T23:00:05.000000000Z"


def test_request_detector_reload_handshake_failure_raises(tmp_path: Path) -> None:
    req_path = tmp_path / "req.json"
    stat_path = tmp_path / "status.json"

    def _responder() -> None:
        for _ in range(50):
            if req_path.exists():
                req = json.loads(req_path.read_text(encoding="utf-8"))
                stat_path.write_text(
                    json.dumps(
                        {
                            "ok": False,
                            "status": "restart_failed",
                            "error": "container exited",
                            "request_id": req["request_id"],
                        }
                    ),
                    encoding="utf-8",
                )
                return
            time.sleep(0.02)

    worker = threading.Thread(target=_responder, daemon=True)
    worker.start()

    with pytest.raises(RuntimeError, match="restart_failed"):
        request_detector_reload(
            force=True,
            wait_seconds=5.0,
            poll_interval=0.05,
            request_path=req_path,
            status_path=stat_path,
            code_root=tmp_path,
        )
    worker.join(timeout=2.0)


def test_request_detector_reload_timeout_raises(tmp_path: Path) -> None:
    req_path = tmp_path / "req.json"
    stat_path = tmp_path / "status.json"

    with pytest.raises(RuntimeError, match="Timed out waiting"):
        request_detector_reload(
            force=True,
            wait_seconds=0.1,
            poll_interval=0.05,
            request_path=req_path,
            status_path=stat_path,
            code_root=tmp_path,
        )


def test_nightly_detector_reload_registered_in_both_defs() -> None:
    pytest.importorskip("dagster")
    from dagster import DefaultScheduleStatus, in_process_executor

    from tinvest_signal_engine import futures_orchestration_defs, orchestration_defs

    for label, defs in (
        ("futures_orchestration_defs", futures_orchestration_defs.defs),
        ("orchestration_defs", orchestration_defs.defs),
    ):
        jobs = {j.name: j for j in defs.jobs}
        scheds = {s.name: s for s in defs.schedules}
        assert "nightly_detector_reload_job" in jobs, label
        assert jobs["nightly_detector_reload_job"].executor_def is in_process_executor, label
        assert "nightly_detector_reload" in scheds, label
        sched = scheds["nightly_detector_reload"]
        assert sched.cron_schedule == "0 2 * * *"
        assert sched.execution_timezone == "Europe/Moscow"
        assert sched.default_status is DefaultScheduleStatus.RUNNING
