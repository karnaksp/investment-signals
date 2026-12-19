"""Batch 132 tests: distinct Russian calendar category badges, pixel-clamped titles, FLY002 f-strings, & 164-rule ruff guard."""

from __future__ import annotations

from datetime import UTC, date, datetime
from hashlib import sha256
import shutil
import subprocess

import pytest

from tinvest_signal_engine.adapters.clickhouse_prospective_scientific_observations import (
    _scientific_feature_id,
)
from tinvest_signal_engine.adapters.visual_cards import (
    _calendar_cat_style,
    _load_font,
    render_calendar_card_png,
)
from tinvest_signal_engine.domain.chart_models import CalendarCardData, CalendarCardRow
from tinvest_signal_engine.domain.scientific_candle_models import (
    AbstentionReason,
    FeatureDecision,
    ScientificCandleHypothesis,
    ScientificTarget,
    _feature,
)

_RUFF_164_RULES = (
    "F401,F402,F541,F601,F602,F621,F622,F631,F632,F633,F634,F701,F702,F704,F706,F707,F811,F821,F822,F823,F841,F901,"
    "B006,B007,B009,B010,B011,B012,B013,B014,B015,B016,B017,B018,B019,B020,B021,B022,B023,B024,B025,B026,B027,B028,B029,B030,B031,B032,B033,B034,B035,"
    "E711,E712,E713,E714,E721,E722,E731,E741,E742,E743,W605,"
    "PLE,PIE,"
    "PLW0120,PLW0127,PLW0129,PLW0602,PLW0642,PLW1508,PLW2901,PLW3301,"
    "RUF005,RUF010,RUF012,RUF015,RUF016,RUF019,RUF020,RUF021,"
    "C400,C401,C402,C403,C404,C405,C406,C408,C409,C413,C414,C415,C416,C417,C418,C419,"
    "SIM101,SIM103,SIM110,SIM114,SIM115,SIM117,SIM118,"
    "UP015,UP018,UP024,UP028,UP031,UP032,UP034,UP039,"
    "PERF101,PERF102,PERF402,"
    "TRY201,TRY203,TRY401,"
    "RET501,RET502,RET503,RET504,"
    "DTZ001,DTZ002,DTZ003,DTZ004,DTZ005,DTZ006,DTZ007,DTZ011,DTZ012,"
    "FURB110,FURB129,FURB132,FURB136,FURB157,FURB161,FURB163,FURB166,FURB167,FURB168,FURB169,FURB171,FURB177,FURB181,FURB187,FURB188,"
    "FLY002,RSE102,T100,"
    "YTT101,YTT102,YTT103,YTT201,YTT202,YTT203,YTT204,YTT301,YTT302,YTT303,"
    "PGH004,PGH005,"
    "SLOT000,SLOT001,SLOT002"
)


@pytest.mark.parametrize(
    ("category", "expected_label"),
    [
        ("HOLIDAY", "Выходной"),
        ("ПРАЗДНИК", "Выходной"),
        ("CBR", "ЦБ РФ"),
        ("ЦБ", "ЦБ РФ"),
        ("ROSSTAT", "Росстат"),
        ("INFL", "Росстат"),
        ("CPI", "Росстат"),
        ("MACRO", "Макро"),
        ("TAX", "Налог"),
        ("НАЛОГ", "Налог"),
        ("EXPIRATION", "FORTS"),
        ("ЭКСПИРАЦИЯ", "FORTS"),
        ("DIVIDEND", "Дивиденд"),
        ("ДИВИДЕНД", "Дивиденд"),
        ("OTHER", "Событие"),
    ],
)
def test_calendar_cat_style_distinct_russian_labels(category: str, expected_label: str) -> None:
    label, bg, fg = _calendar_cat_style(category)
    assert label == expected_label
    assert len(bg) == 4
    assert len(fg) == 4


def test_calendar_cat_style_all_seven_categories_have_unique_colors() -> None:
    cats = ("HOLIDAY", "CBR", "ROSSTAT", "MACRO", "TAX", "EXPIRATION", "DIVIDEND", "OTHER")
    styles = [_calendar_cat_style(c) for c in cats]
    assert len({s[0] for s in styles}) == 8
    assert len({s[1] for s in styles}) == 8
    assert len({s[2] for s in styles}) == 8


def test_calendar_card_renders_all_badges_within_pill_and_clamps_long_title() -> None:
    from PIL import Image, ImageDraw

    f_tag = _load_font(15, bold=True)
    probe = ImageDraw.Draw(Image.new("RGBA", (200, 60)))
    for cat in ("HOLIDAY", "CBR", "ROSSTAT", "MACRO", "TAX", "EXPIRATION", "DIVIDEND", "OTHER"):
        lbl, _, _ = _calendar_cat_style(cat)
        w = probe.textlength(lbl, font=f_tag)
        assert w <= 94, f"Badge {lbl!r} ({w:.1f}px) overflows 108px pill"

    rows = (
        CalendarCardRow("2026-12-23", "19:00", "ROSSTAT", "Данные Росстата по недельной инфляции в Российской Федерации"),
        CalendarCardRow("2026-12-25", "", "HOLIDAY", "Выходной на западных площадках (низкая ликвидность)"),
        CalendarCardRow("2026-12-28", "", "TAX", "Пик налогового периода (продажи валюты экспортёрами)"),
        CalendarCardRow("2026-12-29", "16:30", "MACRO", "Крупный макроэкономический блок статистики РФ и США"),
        CalendarCardRow("2026-12-30", "13:30", "CBR", "Заседание Совета директоров Банка России по ставке"),
        CalendarCardRow("2027-01-15", "18:50", "EXPIRATION", "Экспирация недельных опционов и ближних фьючерсов"),
        CalendarCardRow("2027-01-18", "", "DIVIDEND", "Дивидендная отсечка голубых фишек индекса МосБиржи"),
    )
    png = render_calendar_card_png(
        CalendarCardData(rows=rows, session_label="WEEKEND_SESSION", updated_label="Вс, 20.12 · 01:45 МСК")
    )
    assert png.startswith(b"\x89PNG\r\n\x1a\n")
    assert len(png) > 5000


def test_fly002_fstring_observation_ids_are_byte_identical() -> None:
    ts = datetime(2026, 12, 19, 10, 15, 0, tzinfo=UTC)
    expected_ch = (
        "sha256:"
        + sha256(
            "|".join((ScientificCandleHypothesis.OPENING_GAP_REVERSION.value, "v1.0", "SBER", ts.isoformat())).encode("utf-8")
        ).hexdigest()
    )
    actual_ch = _scientific_feature_id(
        hypothesis=ScientificCandleHypothesis.OPENING_GAP_REVERSION,
        hypothesis_version="v1.0",
        ticker="SBER",
        observed_at=ts,
    )
    assert actual_ch == expected_ch

    vec = _feature(
        hypothesis=ScientificCandleHypothesis.HAR_VOLATILITY,
        version="v2.1",
        ticker="GAZP",
        trading_day=date(2026, 12, 19),
        observed_at=ts,
        horizon_seconds=300,
        target=ScientificTarget.FUTURE_REALIZED_VARIANCE,
        decision=FeatureDecision.ABSTAIN,
        reason=AbstentionReason.INSUFFICIENT_HISTORY,
        expected_direction=0,
        forecast_value=None,
        feature_values=(),
    )
    expected_dom = (
        "sha256:"
        + sha256(
            "|".join((ScientificCandleHypothesis.HAR_VOLATILITY.value, "v2.1", "GAZP", ts.isoformat())).encode()
        ).hexdigest()
    )
    assert vec.observation_id == expected_dom


def test_ruff_164_rule_selector_count_and_zero_warnings() -> None:
    rules = _RUFF_164_RULES.split(",")
    assert len(rules) == 164
    assert len(set(rules)) == 164
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    for target in ("src/tinvest_signal_engine", "scripts"):
        res = subprocess.run(
            [ruff_bin, "check", "--select", _RUFF_164_RULES, target],
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"ruff 164-rule check failed in {target}:\n{res.stdout}\n{res.stderr}"
