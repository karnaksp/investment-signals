"""Batch 269 tests: 5-tier /corr color ramp and /check verdict Russian pluralization."""

from __future__ import annotations

from types import SimpleNamespace

from tinvest_signal_engine.adapters.visual_cards import (
    _corr_tile_style,
    _format_checklist_verdict_counts,
    render_correlation_matrix_png,
    render_pretrade_checklist_png,
)


def test_corr_tile_style_five_tier_ramp() -> None:
    diag_bg, _ = _corr_tile_style(1.0, is_diag=True)
    none_bg, _ = _corr_tile_style(None, is_diag=False)
    zero_bg, _ = _corr_tile_style(0.0, is_diag=False)
    pos_weak_bg, _ = _corr_tile_style(0.23, is_diag=False)
    pos_mid_bg, pos_mid_fg = _corr_tile_style(0.42, is_diag=False)
    pos_strong_bg, pos_strong_fg = _corr_tile_style(0.66, is_diag=False)
    pos_max_bg, pos_max_fg = _corr_tile_style(0.85, is_diag=False)
    neg_weak_bg, _ = _corr_tile_style(-0.25, is_diag=False)
    neg_mid_bg, _ = _corr_tile_style(-0.42, is_diag=False)
    neg_strong_bg, neg_strong_fg = _corr_tile_style(-0.60, is_diag=False)
    neg_max_bg, neg_max_fg = _corr_tile_style(-0.85, is_diag=False)

    assert len(
        {
            diag_bg,
            zero_bg,
            pos_weak_bg,
            pos_mid_bg,
            pos_strong_bg,
            pos_max_bg,
            neg_weak_bg,
            neg_mid_bg,
            neg_strong_bg,
            neg_max_bg,
        }
    ) == 10
    assert none_bg == zero_bg
    assert pos_mid_bg != pos_strong_bg
    assert pos_mid_fg == (248, 250, 252, 255)
    assert pos_strong_fg == (255, 255, 255, 255)
    assert pos_max_fg == (255, 255, 255, 255)
    assert neg_strong_fg == (255, 255, 255, 255)
    assert neg_max_fg == (255, 255, 255, 255)


def test_format_checklist_verdict_counts_russian_pluralization() -> None:
    assert _format_checklist_verdict_counts(3, 2, 1) == "3 ОК · 2 риска · 1 стоп"
    assert _format_checklist_verdict_counts(6, 0, 0) == "6 ОК · 0 рисков · 0 стопов"
    assert _format_checklist_verdict_counts(1, 1, 2) == "1 ОК · 1 риск · 2 стопа"
    assert _format_checklist_verdict_counts(0, 5, 5) == "0 ОК · 5 рисков · 5 стопов"


def test_corr_and_checklist_render_smoke() -> None:
    corr_data = SimpleNamespace(
        session_label="CLOSED",
        period_label="16.12–20.12",
        tickers=("SBER", "GAZP", "LKOH"),
        matrix=(
            (1.0, 0.66, 0.23),
            (0.66, 1.0, 0.42),
            (0.23, 0.42, 1.0),
        ),
        strongest_pair=("SBER", "GAZP", 0.66),
        weakest_pair=("SBER", "LKOH", 0.23),
    )
    corr_png = render_correlation_matrix_png(corr_data)
    assert corr_png.startswith(b"\x89PNG")

    checklist_res = SimpleNamespace(
        ticker="SBER",
        side="long",
        score=3,
        max_score=6,
        gates=(
            SimpleNamespace(name="Сессия MOEX", status="fail", detail="Закрыта"),
            SimpleNamespace(name="Лимит риска", status="warn", detail="Не задан"),
            SimpleNamespace(name="Уровни PDH/PDL", status="warn", detail="Впритык"),
            SimpleNamespace(name="Анти-тильт", status="pass", detail="ОК"),
            SimpleNamespace(name="Концентрация", status="pass", detail="ОК"),
            SimpleNamespace(name="Новостной фон", status="pass", detail="ОК"),
        ),
        verdict="Высокий риск ошибки — лучше пропустить",
    )
    check_png = render_pretrade_checklist_png(
        checklist_res,
        last_price=270.75,
        updated_label="09:40 МСК",
    )
    assert check_png.startswith(b"\x89PNG")
