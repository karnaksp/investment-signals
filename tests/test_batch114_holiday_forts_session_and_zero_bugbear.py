"""Batch 114 tests: holiday-aware FORTS reopening in /session, HTML escape, & zero ruff bugbear/PLE."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import shutil
import subprocess

import pytest

from tinvest_signal_engine.domain.moex_schedule import (
    MoexSessionClock,
    compute_moex_session_clock,
    format_moex_session_html,
)

_MSK = timezone(timedelta(hours=3))


def test_forts_weekend_reopen_skips_monday_moex_holidays() -> None:
    # Normal Sunday -> Monday trading day
    sun_normal = datetime(2026, 12, 20, 0, 30, tzinfo=_MSK).astimezone(timezone.utc)
    assert compute_moex_session_clock(sun_normal).forts_status == "Закрыта до понедельника"

    # Sunday before Defender of the Fatherland Day (Mon 2026-02-23)
    sun_feb = datetime(2026, 2, 22, 12, 0, tzinfo=_MSK).astimezone(timezone.utc)
    assert compute_moex_session_clock(sun_feb).forts_status == "Закрыта до Вт (24.02)"

    # Sunday before International Women's Day (Mon 2027-03-08)
    sun_mar = datetime(2027, 3, 7, 12, 0, tzinfo=_MSK).astimezone(timezone.utc)
    assert compute_moex_session_clock(sun_mar).forts_status == "Закрыта до Вт (09.03)"


def test_format_moex_session_html_escapes_fields() -> None:
    clock = MoexSessionClock(
        now_msk_str="Вс, 20.12 <test>",
        is_weekend=True,
        tqbr_status="Закрыта & пауза",
        forts_status="До <Вт>",
        next_event_title="Открытие & аукцион",
        countdown_str="9ч <23м>",
        liquidity_tip="Лимитки & осторожность",
    )
    out = format_moex_session_html(clock)
    assert "&lt;test&gt;" in out
    assert "Закрыта &amp; пауза" in out
    assert "До &lt;Вт&gt;" in out
    assert "Открытие &amp; аукцион" in out
    assert "9ч &lt;23м&gt;" in out
    assert "Лимитки &amp; осторожность" in out


def test_zero_ruff_bugbear_ple_warnings_in_src() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    res = subprocess.run(
        [
            ruff_bin,
            "check",
            "--select",
            "B006,B009,B010,B015,B018,B023,B026,B029,B030,B033,E711,E712,E721,E722,PLE,F402,F601,F602,F632,F633,F811,F821,F822,F823",
            "src/tinvest_signal_engine",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"ruff bugbear/PLE check failed:\n{res.stdout}\n{res.stderr}"
