"""Batch 130 tests: /recap overnight pre-10:00 MSK date truthfulness & permanent 129-rule ruff guard."""

from __future__ import annotations

from datetime import datetime, timezone
import shutil
import subprocess

import pytest

from tinvest_signal_engine.services.evening_recap_worker import build_evening_recap_payload

_RUFF_129_RULES = (
    "F401,F402,F541,F601,F602,F621,F622,F631,F632,F633,F634,F701,F702,F704,F706,F707,F811,F821,F822,F823,F841,F901,"
    "B006,B007,B009,B010,B011,B012,B013,B014,B015,B016,B017,B018,B019,B020,B021,B022,B023,B024,B025,B026,B027,B028,B029,B030,B031,B032,B033,B034,B035,"
    "E711,E712,E713,E714,E721,E722,E731,E741,E742,E743,W605,"
    "PLE,PIE,"
    "PLW0120,PLW0127,PLW0129,PLW0602,PLW0642,PLW1508,PLW2901,PLW3301,"
    "RUF005,RUF010,RUF012,RUF015,RUF016,RUF019,RUF020,RUF021,"
    "C400,C401,C402,C403,C404,C405,C406,C408,C409,C413,C414,C415,C416,C417,C418,C419,"
    "SIM101,SIM103,SIM110,SIM114,SIM117,SIM118,"
    "UP015,UP018,UP024,UP028,UP031,UP032,UP034,UP039,"
    "PERF101,PERF102,PERF402,"
    "TRY201,TRY203,TRY401,"
    "RET501,RET502,RET503,RET504,"
    "DTZ001,DTZ002,DTZ003,DTZ004,DTZ005,DTZ006,DTZ007,DTZ011,DTZ012"
)


@pytest.mark.parametrize(
    ("now_utc", "date_label", "expected_header"),
    [
        # Sunday 01:35 MSK (before 10:00 open) -> Saturday 19.12.2026
        (datetime(2026, 12, 19, 22, 35, tzinfo=timezone.utc), "", "Итоги выходной сессии · 19.12.2026"),
        # Sunday 19:00 MSK -> Sunday 20.12.2026
        (datetime(2026, 12, 20, 16, 0, tzinfo=timezone.utc), "", "Итоги выходной сессии · 20.12.2026"),
        # Monday 07:00 MSK (pre-open) -> Sunday 20.12.2026
        (datetime(2026, 12, 21, 4, 0, tzinfo=timezone.utc), "", "Итоги выходной сессии · 20.12.2026"),
        # Explicit Friday override always wins
        (datetime(2026, 12, 21, 4, 0, tzinfo=timezone.utc), "18.12.2026", "Итоги основной сессии · 18.12.2026"),
    ],
)
def test_evening_recap_overnight_date_truthfulness(
    now_utc: datetime,
    date_label: str,
    expected_header: str,
) -> None:
    _png, cap = build_evening_recap_payload(
        prices={"SBER_TQBR": {"last": 270.0, "change_pct": 0.5}},
        levels={},
        news_titles=[],
        delivered_today=0,
        date_label=date_label,
        now=now_utc,
    )
    assert expected_header in cap


def test_ruff_129_rule_selector_count_and_zero_warnings() -> None:
    rules = _RUFF_129_RULES.split(",")
    assert len(rules) == 129
    assert len(set(rules)) == 129
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    for target in ("src/tinvest_signal_engine", "scripts"):
        res = subprocess.run(
            [ruff_bin, "check", "--select", _RUFF_129_RULES, target],
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"ruff 129-rule check failed in {target}:\n{res.stdout}\n{res.stderr}"
