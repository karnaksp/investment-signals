"""Batch 109 tests: /curve flat count, /sectors label-bar gap proof & strict 4-char FORTS fallback hardening."""

from __future__ import annotations

import io
from pathlib import Path
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    _CARD,
    render_futures_curves_overview_png,
    render_sector_bars_png,
)
from tinvest_signal_engine.domain.chart_models import (
    SectorBarItem,
    SectorPerformanceData,
    build_parity_chart_data,
)
from tinvest_signal_engine.domain.divergence_radar import _find_moex_change
from tinvest_signal_engine.domain.key_levels import _match_moex_price

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def test_domain_has_no_unbounded_spbfut_startswith_bypass() -> None:
    violations: list[str] = []
    for path in sorted(Path("src/tinvest_signal_engine/domain").glob("*.py")):
        for idx, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if ".startswith(" in line and "_SPBFUT" in line:
                violations.append(f"{path}:{idx}: {line.strip()[:110]}")
    assert not violations, "Unbounded _SPBFUT startswith bypass found:\n" + "\n".join(violations)


def test_divergence_parity_and_key_levels_reject_false_prefix_collisions_and_prefer_active() -> None:
    fake_collisions = {
        "SIBN_SPBFUT": {"last": 500.0, "change_pct": 1.0},
        "SVCB_SPBFUT": {"last": 15.0, "change_pct": -0.5},
        "GDABC_SPBFUT": {"last": 3700.0, "change_pct": 0.3},
    }
    assert _find_moex_change("SI", fake_collisions) is None
    assert _find_moex_change("SV", fake_collisions) is None
    assert _find_moex_change("GD", fake_collisions) is None
    assert _match_moex_price("SI", fake_collisions) is None
    assert _match_moex_price("SV", fake_collisions) is None
    assert _match_moex_price("GD", fake_collisions) is None

    quotes = [SimpleNamespace(symbol="GC=F", change_pct=1.2)]
    assert build_parity_chart_data(quotes, fake_collisions) is None

    # Active GDH7 always beats expired GDZ5/GDZ6
    mixed = {
        "GDZ5_SPBFUT": {"last": 2700.0, "change_pct": 0.2},
        "GDZ6_SPBFUT": {"last": 3600.0, "change_pct": 0.1},
        "GDH7_SPBFUT": {"last": 3700.0, "change_pct": 0.7},
    }
    assert _find_moex_change("GD", mixed) == ("GDH7", 0.7)
    assert _match_moex_price("GD", mixed) == ("GDH7", 3700.0, 0.7)
    parity_active = build_parity_chart_data(quotes, mixed)
    assert parity_active is not None
    assert any(it.moex_ticker == "GDH7" for it in parity_active.items)

    # Expired-only 4-char FORTS contract still works (preserves Batch 70/73 contract)
    expired_only = {"GDZ6_SPBFUT": {"last": 3600.0, "change_pct": 0.1}}
    assert _find_moex_change("GD", expired_only) == ("GDZ6", 0.1)
    assert _match_moex_price("GD", expired_only) == ("GDZ6", 3600.0, 0.1)
    parity_expired = build_parity_chart_data(quotes, expired_only)
    assert parity_expired is not None
    assert any(it.moex_ticker == "GDZ6" for it in parity_expired.items)


def test_curves_overview_flat_count_and_sector_bars_pixel_gap() -> None:
    curves = (
        SimpleNamespace(
            root="SI",
            title_ru="USD/RUB (Si)",
            points=(SimpleNamespace(contract="SIH7"), SimpleNamespace(contract="SIU7")),
            structure_label_ru="Контанго",
            implied_annual_carry_pct=6.8,
            total_curve_pct=3.5,
        ),
        SimpleNamespace(
            root="NG",
            title_ru="Природный газ (NG)",
            points=(SimpleNamespace(contract="NGZ6"), SimpleNamespace(contract="NGG7")),
            structure_label_ru="Бэквордация",
            implied_annual_carry_pct=-42.0,
            total_curve_pct=-12.0,
        ),
        SimpleNamespace(
            root="EQ",
            title_ru="Ровная кривая",
            points=(SimpleNamespace(contract="EQH7"), SimpleNamespace(contract="EQU7")),
            structure_label_ru="Флэт",
            implied_annual_carry_pct=0.0,
            total_curve_pct=0.0,
        ),
    )
    c_png = render_futures_curves_overview_png(curves, updated_label="00:00 МСК")
    assert c_png.startswith(_PNG_MAGIC)
    vc_src = Path("src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert "n_flat = max(0, len(all_curves) - n_cont - n_back)" in vc_src
    assert 'regime_summary += f" / {n_flat} флэт"' in vc_src

    sec_data = SectorPerformanceData(
        bars=(
            SectorBarItem("Фьючерсы", 0.07, 8, 5, 16, "NAH7", 0.89),
            SectorBarItem("Нефтегаз", 0.0, 4, 4, 8, "ROSN", 0.0),
            SectorBarItem("Энергетика и пром.", -0.71, 3, 8, 12, "SGZH", -2.58),
        ),
        total_instruments=36,
        session_label="Биржа закрыта",
        updated_label="00:00 МСК",
    )
    s_png = render_sector_bars_png(sec_data)
    assert s_png.startswith(_PNG_MAGIC)
    img = Image.open(io.BytesIO(s_png)).convert("RGB")
    card_bg = _CARD[:3]
    px = img.load()
    assert px is not None
    # Verify >= 10 pure white columns between "Энергетика и пром." label and its red bar
    best_gap = 0
    cur_gap = 0
    for x in range(280, 340):
        if all(px[x, y] == card_bg for y in range(365, 425)):
            cur_gap += 1
            best_gap = max(best_gap, cur_gap)
        else:
            cur_gap = 0
    assert best_gap >= 10, f"Tight gap between sector label and bar! max pure-card gap={best_gap}px"
