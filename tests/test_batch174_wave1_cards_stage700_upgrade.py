"""Batch 174 (Stages 703-706): Wave-1 /recap, /whatif, and /week upgrade to Stage 700 standards."""

from __future__ import annotations

from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

from PIL import Image, ImageDraw

from tinvest_signal_engine.adapters.visual_cards import (
    _fit_font,
    render_equity_curve_png,
    render_moex_heatmap_png,
    render_weekly_scorecard_png,
)
from tinvest_signal_engine.domain.chart_models import (
    EquityCurveData,
    HeatmapTile,
    SectorHeatmapData,
)


def test_recap_heatmap_uses_semantic_session_pill_and_clamps_long_footer() -> None:
    tiles = tuple(HeatmapTile(ticker=f"T{i:02d}", sector="Финансы", price=100.0 + i, change_pct=float(i - 3)) for i in range(8))
    hm = SectorHeatmapData(
        session_label="MAIN_ACTIVE",
        total_instruments=8,
        advancing=4,
        declining=3,
        sectors=(("Финансы", tiles),),
        top_gainers=tiles,
        top_losers=tiles,
    )
    img = Image.open(BytesIO(render_moex_heatmap_png(hm))).convert("RGB")
    assert img.size[0] == 1080
    # Top-right semantic MAIN_ACTIVE pill is soft emerald (236, 253, 245)
    assert img.getpixel((1030, 56)) == (236, 253, 245)
    # Rightmost 8px edge of footer card has no emerald/red text overflow
    right_edge = img.crop((1032, img.size[1] - 110, 1040, img.size[1] - 32))
    bad = [p for p in right_edge.getdata() if (p[1] > p[0] + 40) or (p[0] > p[1] + 40)]
    assert not bad

    hm_empty = SectorHeatmapData(
        session_label="CLOSED",
        total_instruments=0,
        advancing=0,
        declining=0,
        sectors=(("Финансы", ()),),
        top_gainers=(),
        top_losers=(),
    )
    img_e = Image.open(BytesIO(render_moex_heatmap_png(hm_empty))).convert("RGB")
    footer_e = img_e.crop((60, img_e.size[1] - 105, 500, img_e.size[1] - 32))
    vivid = [p for p in footer_e.getdata() if (p[1] > p[0] + 40) or (p[0] > p[1] + 40)]
    assert not vivid

    root = Path(__file__).resolve().parents[1]
    vc_src = (root / "src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert vc_src.count("_session_phase_pill(") >= 11


def test_equity_curve_flat_uses_neutral_slate_and_clamps_note() -> None:
    data = EquityCurveData(
        title="Очень длинный заголовок кривой доходности симуляции портфеля MOEX",
        subtitle="Длинный подзаголовок с описанием периода и параметров стратегии " * 2,
        values=(100_000.0, 100_000.0, 100_000.0),
        labels=("1", "2", "3"),
        unit="₽",
        summary_stats=(("Старт", "100 000 ₽"), ("Итог", "100 000 ₽"), ("Изменение", "0.00%"), ("Сделок", "0")),
        best_line="Лучшая сделка: очень длинное описание " * 3,
        worst_line="Худшая сделка: очень длинное описание " * 3,
    )
    img = Image.open(BytesIO(render_equity_curve_png(data))).convert("RGB")
    assert img.size == (1080, 620)
    plot = img.crop((80, 160, 900, 420))
    vivid = [p for p in plot.getdata() if (p[1] > p[0] + 40) or (p[0] > p[1] + 40)]
    assert not vivid


def test_weekly_scorecard_zero_state_neutral_and_long_verdict_fits() -> None:
    verdict = "Неделя без сделок — используйте свободное время для разбора уровней, новостей и подготовки торгового плана."
    data = SimpleNamespace(
        user_name="Трейдер",
        period_label="14–20 декабря 2026",
        journal_trades=0,
        journal_total_pct=0.0,
        journal_win_rate_pct=0.0,
        paper_equity_rub=1_000_000.0,
        paper_return_pct=0.0,
        quiz_accuracy_pct=0.0,
        watchlist_count=0,
        active_alerts=0,
        game_points=0,
        bet_streak=0,
        paper_rank_label="Новичок",
        verdict_line=verdict,
    )
    img = Image.open(BytesIO(render_weekly_scorecard_png(data))).convert("RGB")
    assert img.size == (1080, 620)

    canvas = Image.new("RGBA", (1080, 100))
    draw = ImageDraw.Draw(canvas)
    v_txt = f"Вывод: {verdict}"
    fv = _fit_font(draw, v_txt, 948.0, bold=False, start_size=20, min_size=14)
    assert draw.textlength(v_txt, font=fv) <= 948.0
