"""Unit tests for Stage 24 /snap instant 1-screen ticker dossier."""

from __future__ import annotations

from tinvest_signal_engine.domain.recent_signals_view import RecentDeliveredSignal
from tinvest_signal_engine.domain.ticker_snapshot import (
    TickerSnapshotData,
    format_snap_usage_html,
    format_ticker_snapshot_html,
)


def test_format_ticker_snapshot_full_and_minimal() -> None:
    full = TickerSnapshotData(
        ticker="SBER",
        display_name="Сбербанк",
        sector="Финансы",
        last_price=306.5,
        change_pct=1.8,
        change_5m_pct=0.25,
        pdh=305.0,
        pdl=298.0,
        prev_close=301.0,
        in_watchlist=True,
        position_side="long",
        position_entry=300.0,
        position_pnl_pct=2.17,
        alert_summaries=("≥310", "PDL"),
        recent_news=(("POSITIVE", "Сбер отчитался о рекордной прибыли"),),
        recent_signals=(RecentDeliveredSignal("SBER", "volume_spike", "long", "18.12 14:10 МСК", 0.85),),
        session_label="Основная сессия MOEX",
    )
    html_full = format_ticker_snapshot_html(full)
    assert "SBER" in html_full
    assert "Сбербанк" in html_full
    assert "выше PDH" in html_full
    assert "В избранном" in html_full
    assert "+2.17%" in html_full
    assert "Сбер отчитался" in html_full
    assert "Всплеск объёма" in html_full

    minimal = TickerSnapshotData(
        ticker="GAZP",
        display_name="Газпром",
        sector="Нефтегаз",
        last_price=128.0,
        change_pct=-1.2,
        pdh=135.0,
        pdl=130.0,
        prev_close=131.0,
    )
    html_min = format_ticker_snapshot_html(minimal)
    assert "ниже PDL" in html_min
    assert "Ваш контур" not in html_min
    assert "Свежие новости" not in html_min

    mid = TickerSnapshotData(
        ticker="LKOH",
        display_name="Лукойл",
        sector="Нефтегаз",
        last_price=7050.0,
        change_pct=0.1,
        pdh=7100.0,
        pdl=7000.0,
        prev_close=7040.0,
    )
    assert "50% от PDL" in format_ticker_snapshot_html(mid)
    assert "/snap SBER" in format_snap_usage_html()
