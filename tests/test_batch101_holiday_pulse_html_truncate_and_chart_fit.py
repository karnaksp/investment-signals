"""Batch 101 tests: holiday-aware /pulse basis, HTML-safe TG truncation, chart KPI fit & /bet thread forwarding."""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

from tinvest_signal_engine.adapters.telegram_command_replies import _safe_truncate_html
from tinvest_signal_engine.adapters.visual_cards import render_ticker_chart_png
from tinvest_signal_engine.domain.chart_models import (
    IntradayChartSeries,
    IntradayPoint,
    format_pulse_basis,
)

_TAG_RE = re.compile(r"<(/?)(b|strong|i|em|u|ins|s|strike|del|code|pre|a|blockquote|tg-spoiler)(?:\s[^>]*)?>", re.IGNORECASE)


def _tag_stack(text: str) -> list[str]:
    stack: list[str] = []
    for m in _TAG_RE.finditer(text):
        is_close = bool(m.group(1))
        tag = m.group(2).lower()
        if not is_close:
            stack.append(tag)
        else:
            for idx in range(len(stack) - 1, -1, -1):
                if stack[idx] == tag:
                    del stack[idx:]
                    break
    return stack


def test_format_pulse_basis_handles_holidays_and_weekends() -> None:
    msk = timezone(timedelta(hours=3))
    is_closed, note = format_pulse_basis(datetime(2026, 12, 16, 12, 30, tzinfo=msk))
    assert is_closed is False
    assert "Текущий день" in note
    assert "16 дек" in note

    is_closed, note = format_pulse_basis(datetime(2026, 12, 19, 15, 0, tzinfo=msk))
    assert is_closed is True
    assert "пятницы, 18 дек" in note

    is_closed, note = format_pulse_basis(datetime(2026, 12, 20, 11, 0, tzinfo=msk))
    assert is_closed is True
    assert "пятницы, 18 дек" in note

    # Friday 2027-01-01 holiday -> Thursday 31 Dec
    is_closed, note = format_pulse_basis(datetime(2027, 1, 1, 14, 0, tzinfo=msk))
    assert is_closed is True
    assert "четверга, 31 дек" in note
    assert "праздник MOEX" in note

    # Saturday 2027-01-02 (holiday + weekend) -> still Thursday 31 Dec (NOT Friday 1 Jan!)
    is_closed, note = format_pulse_basis(datetime(2027, 1, 2, 14, 0, tzinfo=msk))
    assert is_closed is True
    assert "четверга, 31 дек" in note
    assert "пятницы, 1 янв" not in note

    # Friday 2026-05-01 holiday -> Thursday 30 Apr
    is_closed, note = format_pulse_basis(datetime(2026, 5, 1, 12, 0, tzinfo=msk))
    assert is_closed is True
    assert "четверга, 30 апр" in note
    assert "праздник MOEX" in note


def test_safe_truncate_html_preserves_balanced_tags_and_entities() -> None:
    short = "<b>Привет</b>"
    assert _safe_truncate_html(short, 100) == short

    nested = "<b>Заголовок</b>\n<i><code>" + ("A" * 120) + "</code></i>"
    cut = _safe_truncate_html(nested, 100)
    assert len(cut) <= 100
    assert cut.endswith("</code></i>")
    assert _tag_stack(cut) == []

    dangling_tag = "<b>Заголовок</b> " + ("X" * 20) + "<code>abc"
    cut_tag = _safe_truncate_html(dangling_tag, 42)
    assert len(cut_tag) <= 42
    assert _tag_stack(cut_tag) == []
    assert not re.search(r"<[^>]*$", cut_tag)

    dangling_entity = "<b>Текст</b> " + ("Y" * 20) + "&amp;more"
    cut_ent = _safe_truncate_html(dangling_entity, 38)
    assert len(cut_ent) <= 38
    assert not re.search(r"&[a-zA-Z0-9#]*$", cut_ent)

    link = '<a href="https://example.com">' + ("ссылка " * 25) + "</a>"
    cut_link = _safe_truncate_html(link, 90)
    assert len(cut_link) <= 90
    assert cut_link.endswith("</a>")
    assert _tag_stack(cut_link) == []


def test_render_ticker_chart_png_flat_and_wide_forts_kpi() -> None:
    series = IntradayChartSeries(
        ticker="MXH7",
        instrument_id="MXH7_SPBFUT",
        display_name="Индекс Мосбиржи (фьюч)",
        session_label="MAIN_SESSION",
        period_label="2026-12-19",
        last_price=283500.0,
        change_pct=0.0,
        points=(
            IntradayPoint(label="10:00", price=283200.0, vwap=283300.0),
            IntradayPoint(label="12:00", price=283800.0, vwap=283450.0),
            IntradayPoint(label="14:00", price=283500.0, vwap=283500.0),
        ),
        pdl=282500.0,
        pdh=284900.0,
        position_side="long",
        position_entry=283500.0,
        position_pnl_pct=0.0,
    )
    png = render_ticker_chart_png(series)
    assert png.startswith(b"\x89PNG\r\n\x1a\n")
    assert len(png) > 10_000


def test_bet_redis_unavailable_forwards_thread_id_without_unused_import() -> None:
    src = Path("src/tinvest_signal_engine/services/trader_copilot_service.py").read_text(encoding="utf-8")
    idx = src.index('zero_token_cmd in {"/bet", "/predict"}')
    block = src[idx : idx + 1200]
    assert "_lookup_price" not in block
    assert "Redis недоступен." in block
    assert "message_thread_id" in block[block.index("Redis недоступен.") : block.index("Redis недоступен.") + 260]
