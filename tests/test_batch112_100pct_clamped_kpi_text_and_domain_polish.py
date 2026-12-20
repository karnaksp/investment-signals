"""Batch 112 tests: 100% clamped KPI labels/subtitles, zero stale 2026 FORTS usage hints, & sector HTML escape."""

from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace

from tinvest_signal_engine.adapters.visual_cards import (
    render_breadth_card_png,
    render_hourly_stats_png,
    render_parity_chart_png,
    render_sector_bars_png,
)
from tinvest_signal_engine.domain import chart_models as cm
from tinvest_signal_engine.domain.chart_models import (
    SectorBarItem,
    SectorPerformanceData,
    format_sector_detail_html,
)
from tinvest_signal_engine.domain.trader_profile import TraderProfile, apply_pos_command

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
_STALE_FORTS_RE = re.compile(
    r"\b(?:SI|GD|SV|BR|BM|NG|MX|RI|CR|EU|SR|GZ|LK|CC|PT|PD)[FGHJKMNQUVXZ][456]\b"
)


def test_visual_cards_has_zero_unclamped_kpi_labels_or_subtitles() -> None:
    lines = Path("src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8").splitlines()
    unclamped_sub = [
        f"{i}: {ln.strip()[:120]}"
        for i, ln in enumerate(lines, 1)
        if "font=f_kpi_sub" in ln and "ksub" in ln and "_clamp_text" not in ln and "_clip_text_px" not in ln
    ]
    unclamped_lbl = [
        f"{i}: {ln.strip()[:120]}"
        for i, ln in enumerate(lines, 1)
        if "font=f_kpi_lbl" in ln and "klbl" in ln and "_clamp_text" not in ln and "_clip_text_px" not in ln
    ]
    assert not unclamped_sub, "Unclamped ksub draws remain:\n" + "\n".join(unclamped_sub)
    assert not unclamped_lbl, "Unclamped klbl draws remain:\n" + "\n".join(unclamped_lbl)


def test_domain_has_zero_stale_2026_forts_usage_examples() -> None:
    hits: list[str] = []
    for p in sorted(Path("src/tinvest_signal_engine/domain").glob("*.py")):
        for i, line in enumerate(p.read_text(encoding="utf-8").splitlines(), 1):
            if _STALE_FORTS_RE.search(line) and any(
                k in line for k in ("/", "пример", "Пример", "Напр", "напр", "<code>", "usage", "Закрыть", "Добавить")
            ):
                hits.append(f"{p.name}:{i}: {line.strip()[:120]}")
    assert not hits, "Stale 2024-2026 FORTS usage examples found:\n" + "\n".join(hits)


def test_sector_detail_html_escapes_and_pos_usage_updated(monkeypatch) -> None:
    monkeypatch.setitem(cm._SECTOR_KEY_TO_NAME, "test_sec", "Нефть & <Газ>")
    monkeypatch.setitem(cm.SECTOR_MAP, "A<B&C>", "Нефть & <Газ>")
    empty_html = format_sector_detail_html({}, {}, "test_sec")
    assert "Нефть &amp; &lt;Газ&gt;" in empty_html

    rich_html = format_sector_detail_html(
        {"A<B&C>_TQBR": {"last": 100.0, "change_pct": 1.2, "change_5m_pct": 0.3}},
        {},
        "test_sec",
    )
    assert "Нефть &amp; &lt;Газ&gt;" in rich_html
    assert "A&lt;B&amp;C&gt;" in rich_html

    _, pos_msg = apply_pos_command(TraderProfile(), "")
    assert "NGF7" in pos_msg
    assert "NGZ6" not in pos_msg


def test_clamped_kpi_cards_smoke_render_cleanly() -> None:
    sec_data = SectorPerformanceData(
        bars=(
            SectorBarItem("Финансы и банки", 1.12, 7, 2, 10, "SBER", 2.45),
            SectorBarItem("Энергетика и пром.", -0.71, 3, 8, 12, "SGZH", -2.58),
        ),
        total_instruments=22,
        session_label="Выходной (пред. сессия)",
        updated_label="00:20 МСК",
    )
    assert render_sector_bars_png(sec_data).startswith(_PNG_MAGIC)

    parity = SimpleNamespace(
        session_label="Выходной",
        updated_label="00:20 МСК",
        items=(
            SimpleNamespace(
                label_ru="Золото (очень длинное описание паритета)",
                global_symbol="GC=F",
                moex_ticker="GDH7",
                global_pct=1.2,
                moex_pct=0.5,
                lag_pct=-0.7,
            ),
        ),
    )
    assert render_parity_chart_png(parity).startswith(_PNG_MAGIC)

    breadth = SimpleNamespace(
        total=69,
        advancing=12,
        declining=57,
        unchanged=0,
        adv_pct=17.4,
        dec_pct=82.6,
        flat_pct=0.0,
        above_pdh=3,
        below_pdl=18,
        inside_range=48,
        levels_total=69,
        mean_change_pct=-1.01,
        median_change_pct=-0.85,
        strong_up_count=2,
        strong_down_count=11,
        regime_label_ru="Широкое давление продавцов (очень длинный вердикт)",
        session_label="Биржа закрыта",
        updated_label="00:20 МСК",
    )
    assert render_breadth_card_png(breadth).startswith(_PNG_MAGIC)

    h_bucket = SimpleNamespace(hour_msk=10, count=24, win_rate_pct=66.7, avg_return_pct=0.45)
    hourly = SimpleNamespace(
        days=30,
        total_signals=24,
        best_hour=h_bucket,
        noisiest_hour=h_bucket,
        buckets=(h_bucket,),
        session_label="Биржа закрыта",
        updated_label="00:20 МСК",
    )
    assert render_hourly_stats_png(hourly).startswith(_PNG_MAGIC)
