"""Batch 110 — Stage 450 Grand Milestone tests: _fit_font KPI auto-fit & HTML caption escaping."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace

from PIL import Image, ImageDraw

from tinvest_signal_engine.adapters.visual_cards import (
    _clamp_text,
    _fit_font,
    render_atr_plan_png,
    render_futures_curves_overview_png,
    render_pivot_levels_png,
    render_signal_types_png,
    render_system_health_png,
)
from tinvest_signal_engine.services import visual_card_service as vcs

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def test_fit_font_prevents_curves_kpi_truncation() -> None:
    img = Image.new("RGBA", (1080, 200))
    d = ImageDraw.Draw(img)
    text = "12 контанго / 3 бэкворд. / 1 флэт"
    max_w = 443.0  # kw - 48 for 1080px 2-column KPI grid
    f = _fit_font(d, text, max_w, bold=True, start_size=25, min_size=16)
    assert getattr(f, "size", 0) >= 16
    assert d.textlength(text, font=f) <= max_w
    assert _clamp_text(d, text, f, max_w) == text


def test_curves_overview_12_3_1_and_other_kpi_cards_render_cleanly() -> None:
    curves = tuple(
        [
            SimpleNamespace(
                root=f"C{i}",
                title_ru=f"Контанго {i}",
                points=(SimpleNamespace(contract="SIH7"), SimpleNamespace(contract="SIU7")),
                structure_label_ru="Контанго",
                implied_annual_carry_pct=5.0 + i * 0.5,
                total_curve_pct=2.5 + i * 0.2,
            )
            for i in range(12)
        ]
        + [
            SimpleNamespace(
                root=f"B{i}",
                title_ru=f"Бэквордация {i}",
                points=(SimpleNamespace(contract="NGZ6"), SimpleNamespace(contract="NGG7")),
                structure_label_ru="Бэквордация",
                implied_annual_carry_pct=-10.0 - i * 4.0,
                total_curve_pct=-3.0 - i * 1.0,
            )
            for i in range(3)
        ]
        + [
            SimpleNamespace(
                root="EQ",
                title_ru="Ровная кривая",
                points=(SimpleNamespace(contract="EQH7"), SimpleNamespace(contract="EQU7")),
                structure_label_ru="Флэт",
                implied_annual_carry_pct=0.0,
                total_curve_pct=0.0,
            )
        ]
    )
    assert render_futures_curves_overview_png(curves, updated_label="00:00 МСК").startswith(_PNG_MAGIC)

    health_png = render_system_health_png(
        {
            "session_phase": "WEEKEND",
            "llm_used": 22_555,
            "llm_limit": 150_000,
            "feed_health": {f"RSS_{i}": "ok:5" for i in range(9)},
            "shadow_candidates": 6,
            "cache_30d_ttl": 78_858,
            "watchdog_checked_at": "2026-12-19T21:00:15+00:00",
        },
        updated_label="00:05 МСК",
    )
    assert health_png.startswith(_PNG_MAGIC)

    best_type = SimpleNamespace(
        signal_type="liquidity_sweep_long",
        label_ru="Снятие стопов снизу (очень длинное название)",
        win_rate_pct=72.0,
        avg_return_pct=0.84,
        count=25,
    )
    types_data = SimpleNamespace(
        days=30,
        total_signals=142,
        overall_win_rate_pct=64.8,
        session_label="WEEKEND",
        updated_label="00:05 МСК",
        best_item=best_type,
        items=(best_type,),
    )
    assert render_signal_types_png(types_data).startswith(_PNG_MAGIC)

    pivots = SimpleNamespace(
        ticker="MXH7",
        last_price=282_500.0,
        prev_close=280_100.0,
        pdh=284_000.0,
        pdl=278_500.0,
        pivot=280_866.7,
        r1=283_233.3,
        r2=286_366.7,
        s1=277_733.3,
        s2=275_366.7,
        zone_label_ru="Между Pivot и R1 (очень длинный статус)",
        dist_to_pivot_pct=0.58,
    )
    assert render_pivot_levels_png(pivots, updated_label="00:05 МСК").startswith(_PNG_MAGIC)

    atr_plan = SimpleNamespace(
        ticker="SBER",
        last_price=298.5,
        atr_abs=4.85,
        atr_pct=1.62,
        multiplier=1.5,
        stop_distance_abs=7.28,
        stop_distance_pct=2.44,
        long_stop=291.22,
        long_t1_2r=313.06,
        long_t2_3r=320.34,
        short_stop=305.78,
        short_t1_2r=283.94,
        short_t2_3r=276.66,
        volatility_bucket_ru="Умеренная волатильность",
        source_note="ATR(14) · 15m",
    )
    assert render_atr_plan_png(atr_plan, updated_label="00:05 МСК").startswith(_PNG_MAGIC)


def test_visual_card_service_captions_escape_html(monkeypatch) -> None:
    # 1. build_recent_signals_card
    monkeypatch.setattr(
        vcs,
        "fetch_recent_delivered_signals",
        lambda *_args, **_kwargs: [
            SimpleNamespace(
                signal_id="sig-1",
                ticker="SBER",
                signal_type="liquidity_sweep_long",
                direction="long",
                price=298.5,
                delivered_at=datetime(2026, 12, 19, 12, 0, tzinfo=UTC),
                confidence=0.85,
                verdict_ru="Вход",
                horizon_label="5м",
                return_pct=0.5,
            )
        ],
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.visual_cards.render_recent_signals_png",
        lambda *_args, **_kwargs: _PNG_MAGIC,
    )
    res_sig = vcs.build_recent_signals_card(ticker="<script>&bad>")
    assert res_sig is not None
    _, cap_sig, _ = res_sig
    assert "&lt;SCRIPT&gt;&amp;BAD&gt;" in cap_sig
    assert "<script>" not in cap_sig.lower()

    # 2. build_ticker_snapshot_card
    fake_snap = SimpleNamespace(
        ticker="A<B&C>",
        display_name="Имя & <Тест>",
        sector="Сектор <1> & 2",
        last_price=100.0,
        change_pct=1.25,
        change_5m_pct=0.1,
    )
    monkeypatch.setattr(vcs, "_assemble_ticker_snapshot_data", lambda _t: (fake_snap, None))
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.visual_cards.render_ticker_snapshot_png",
        lambda *_args, **_kwargs: _PNG_MAGIC,
    )
    res_snap = vcs.build_ticker_snapshot_card("SBER")
    assert res_snap is not None
    _, cap_snap, _ = res_snap
    assert "A&lt;B&amp;C&gt;" in cap_snap
    assert "Имя &amp; &lt;Тест&gt;" in cap_snap
    assert "Сектор &lt;1&gt; &amp; 2" in cap_snap

    # 3. build_position_size_card
    fake_plan = SimpleNamespace(
        ticker="X<Y>&Z",
        side="long",
        position_value_rub=100_000.0,
        risk_rub=2_000.0,
        tp_2r=104.0,
        tp_3r=106.0,
    )
    monkeypatch.setattr(vcs, "build_redis_client", lambda: None)
    monkeypatch.setattr(vcs, "_resolve_canonical_ticker_price", lambda _c, _m: ("SBER", 100.0))
    monkeypatch.setattr(
        "tinvest_signal_engine.domain.risk_calculator.compute_position_size",
        lambda **_kw: (fake_plan, ""),
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.visual_cards.render_position_size_png",
        lambda *_args, **_kwargs: _PNG_MAGIC,
    )
    _, cap_pos, _ = vcs.build_position_size_card("SBER", "98")
    assert "X&lt;Y&gt;&amp;Z" in cap_pos
    assert "<Y>" not in cap_pos
