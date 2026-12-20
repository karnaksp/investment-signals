"""Batch 91 tests (Stages 371-374): /chart overlay collision fix, /stress sector beta, /check truncation & zero-safe cards/calculators."""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from tinvest_signal_engine.adapters.visual_cards import (
    render_market_pulse_png,
    render_ticker_chart_png,
    render_weekly_scorecard_png,
)
from tinvest_signal_engine.domain.chart_models import (
    IntradayChartSeries,
    IntradayPoint,
    compute_market_pulse_data,
)
from tinvest_signal_engine.domain.compound_calculator import (
    CompoundResult,
    format_compound_html,
)
from tinvest_signal_engine.domain.futures_curve_view import (
    FuturesCurveData,
    FuturesCurvePoint,
    format_futures_curves_overview_html,
)
from tinvest_signal_engine.domain.kelly_calculator import KellyResult, format_kelly_html
from tinvest_signal_engine.domain.paper_trading import (
    STARTING_CASH_RUB,
    PaperAccount,
    PaperPosition,
    format_paper_portfolio_html,
)
from tinvest_signal_engine.domain.portfolio_stress import SECTOR_BETA_MAP
from tinvest_signal_engine.domain.pretrade_checklist import (
    _classify_position_sector,
    _truncate_words,
)
from tinvest_signal_engine.domain.price_alerts import PriceAlert
from tinvest_signal_engine.domain.trader_profile import ManualPosition, TraderProfile
from tinvest_signal_engine.domain.weekly_scorecard import WeeklyScorecardData
from tinvest_signal_engine.domain.whatif_simulator import (
    SignalTradeOutcome,
    simulate_whatif_equity,
)

# ---------------------------------------------------------------------------
# Stage 371: /chart overlay collision bugfix & cross-alias matching
# ---------------------------------------------------------------------------


def test_chart_overlay_no_prefix_collision_and_matches_aliases() -> None:
    from tinvest_signal_engine.services import visual_card_service as vcs

    prices = {
        "TATN_TQBR": {"last": 650.0, "change_pct": 0.5},
        "SBERP_TQBR": {"last": 290.0, "change_pct": 0.2},
        "BMF7_SPBFUT": {"last": 90.0, "change_pct": 0.1},
        "YDEX_TQBR": {"last": 4200.0, "change_pct": 1.0},
    }
    profile = TraderProfile(
        positions=(
            ManualPosition(ticker="T", side="long", entry_price=3000.0, opened_at=""),
            ManualPosition(ticker="SBER", side="long", entry_price=300.0, opened_at=""),
            ManualPosition(ticker="BR", side="short", entry_price=92.0, opened_at=""),
            ManualPosition(ticker="YNDX", side="long", entry_price=4000.0, opened_at=""),
        ),
    )
    alerts = [
        PriceAlert("a1", "T", "gt", 3100.0, "1", None, ""),
        PriceAlert("a2", "SBER", "gt", 310.0, "1", None, ""),
        PriceAlert("a3", "BR", "lt", 88.0, "1", None, ""),
        PriceAlert("a4", "YNDX", "gt", 4400.0, "1", None, ""),
    ]

    captured: list[IntradayChartSeries] = []

    def _capture_png(s: IntradayChartSeries) -> bytes:
        captured.append(s)
        return b"\x89PNG\r\n\x1a\n"

    fake_adapter = MagicMock()
    fake_adapter.fetch_intraday_series.side_effect = lambda t, **_kw: (
        f"{t}_SPBFUT" if t.startswith("BM") else f"{t}_TQBR",
        [{"bucket_utc": "2026-12-19T09:00:00Z", "close_px": prices[f"{t}_SPBFUT" if t.startswith("BM") else f"{t}_TQBR"]["last"]}],
    )

    with (
        patch.object(vcs, "build_redis_client", return_value=MagicMock()),
        patch.object(vcs, "_load_dict", side_effect=lambda _rc, k: prices if k == "market:moex:prices" else {}),
        patch.object(vcs, "RedisMarketRegimeStore") as m_reg,
        patch.object(vcs, "RedisTraderProfileStore") as m_prof,
        patch("tinvest_signal_engine.adapters.redis_price_alerts.RedisPriceAlertStore") as m_al,
        patch.object(vcs, "_build_ch_adapter", return_value=fake_adapter),
        patch.object(vcs, "render_ticker_chart_png", side_effect=_capture_png),
    ):
        m_reg.return_value.load_regime.return_value = SimpleNamespace(session_phase=SimpleNamespace(value="MAIN_SESSION"))
        m_prof.return_value.load.return_value = profile
        m_al.return_value.load.return_value = alerts

        vcs.build_ticker_chart_card("TATN")
        assert captured[-1].position_side is None
        assert captured[-1].alert_prices == ()

        vcs.build_ticker_chart_card("SBERP")
        assert captured[-1].position_side is None
        assert captured[-1].alert_prices == ()

        vcs.build_ticker_chart_card("BMF7")
        assert captured[-1].position_side == "short"
        assert captured[-1].position_entry == 92.0
        assert captured[-1].alert_prices == (88.0,)

        vcs.build_ticker_chart_card("YDEX")
        assert captured[-1].position_side == "long"
        assert captured[-1].position_entry == 4000.0
        assert captured[-1].alert_prices == (4400.0,)


# ---------------------------------------------------------------------------
# Stage 372: /stress sector beta & FORTS classification
# ---------------------------------------------------------------------------


def test_stress_sector_beta_and_classification() -> None:
    assert "Энергетика и пром." in SECTOR_BETA_MAP
    assert SECTOR_BETA_MAP["Энергетика и пром."] == 1.00
    assert _classify_position_sector("BR") == "Фьючерсы"
    assert _classify_position_sector("IRAO") == "Энергетика и пром."
    assert _classify_position_sector("YNDX") == "IT и ритейл"

    from tinvest_signal_engine.services import visual_card_service as vcs

    profile = TraderProfile(
        positions=(
            ManualPosition(ticker="BR", side="long", entry_price=90.0, opened_at=""),
            ManualPosition(ticker="IRAO", side="long", entry_price=3.5, opened_at=""),
        ),
        risk_rub=5000.0,
    )
    with (
        patch.object(vcs, "build_redis_client", return_value=MagicMock()),
        patch.object(vcs, "_load_dict", return_value={}),
        patch.object(vcs, "RedisTraderProfileStore") as m_prof,
    ):
        m_prof.return_value.load.return_value = profile
        rep, err = vcs._compute_portfolio_stress_for_user(user_id="1", user_name="Test")
        assert err is None
        assert rep is not None
        # BR (beta 1.30) + IRAO (beta 1.00), each 100k -> average beta 1.15 -> -1% shock = -1.15%
        sc_m1 = next(s for s in rep.scenarios if s.shock_pct == -1.0)
        assert abs(sc_m1.pnl_pct - (-1.15)) < 0.01


# ---------------------------------------------------------------------------
# Stage 373: /check word-boundary truncation & /digest escaping/zero-safe
# ---------------------------------------------------------------------------


def test_truncate_words_no_mid_word_cut() -> None:
    headline = "Иран предложил снять санкции с судов, незаконно прошедших через Ормузский пролив"
    res = _truncate_words(headline, 65)
    assert res.endswith("…")
    assert len(res) <= 65
    assert "через…" in res
    assert "через О" not in res
    assert _truncate_words("Короткий заголовок", 65) == "Короткий заголовок"


def test_personal_digest_zero_safe_and_escaped() -> None:
    from tinvest_signal_engine.services import visual_card_service as vcs

    profile = TraderProfile(
        watchlist=("A&B",),
        positions=(ManualPosition(ticker="S<B>", side="long", entry_price=100.0, opened_at=""),),
    )
    prices = {
        "A&B_TQBR": {"last": 50.0, "change_pct": -0.001},
        "S<B>_TQBR": {"last": 99.998, "change_pct": 0.0},
    }
    with (
        patch.object(vcs, "build_redis_client", return_value=MagicMock()),
        patch.object(vcs, "_load_dict", side_effect=lambda _rc, k: prices if k == "market:moex:prices" else {}),
        patch.object(vcs, "RedisMarketRegimeStore") as m_reg,
        patch.object(vcs, "RedisTraderProfileStore") as m_prof,
        patch("tinvest_signal_engine.adapters.redis_price_alerts.RedisPriceAlertStore") as m_al,
        patch("tinvest_signal_engine.adapters.redis_trade_journal.RedisTradeJournalStore") as m_j,
        patch.object(vcs, "RedisNewsHubStore") as m_news,
    ):
        m_reg.return_value.load_regime.return_value = None
        m_reg.return_value.load_global_quotes.return_value = []
        m_prof.return_value.load.return_value = profile
        m_al.return_value.load.return_value = []
        m_j.return_value.load.return_value = []
        m_news.return_value.recent_clusters.return_value = []

        data = vcs._assemble_personal_digest_data()
        assert any("S&lt;B&gt;" in s and "-0.00%" not in s and "0.00%" in s for s in data.positions_summary)
        assert any("A&amp;B" in s and "-0.00%" not in s and "0.00%" in s for s in data.watch_movers)


# ---------------------------------------------------------------------------
# Stage 374: Zero-safe PNG cards & calculators
# ---------------------------------------------------------------------------


def test_calculators_zero_safe_formatting() -> None:
    acc = PaperAccount(
        user_id="1",
        user_name="Alex",
        cash_rub=STARTING_CASH_RUB - 100_000.0,
        realized_pnl_rub=-0.1,
        positions=(PaperPosition(ticker="SBER", side="long", entry_price=300.0, notional_rub=100_000.0, opened_at=""),),
    )
    paper_html = format_paper_portfolio_html(
        acc,
        moex_prices={"SBER_TQBR": {"last": 299.999}},
        all_accounts={"1": acc, "2": PaperAccount(user_id="2", user_name="Bob", cash_rub=STARTING_CASH_RUB - 1.0)},
    )
    assert "-0.00%" not in paper_html
    assert "-0 ₽" not in paper_html
    assert "0 ₽" in paper_html

    curve_eq = simulate_whatif_equity([SignalTradeOutcome("SBER", "sweep", -0.001)], fee_pct=0.0)
    assert "-0.0%" not in dict(curve_eq.summary_stats)["Доход"]
    assert "-0.00%" not in curve_eq.best_line
    assert "-0.00%" not in curve_eq.worst_line

    c_html = format_futures_curves_overview_html(
        [
            FuturesCurveData(
                root="BM",
                title_ru="Мини-Brent",
                points=(
                    FuturesCurvePoint("BMF7", date(2027, 1, 15), "янв 27", 90.0, 27),
                    FuturesCurvePoint("BMG7", date(2027, 2, 15), "фев 27", 90.0, 58),
                ),
                front_to_next_pct=0.0,
                structure_label_ru="Плоская",
                interpretation_ru="Без наклона",
                total_curve_pct=-0.001,
                implied_annual_carry_pct=-0.01,
            )
        ]
    )
    assert "-0.00%" not in c_html
    assert "-0.0%" not in c_html

    k_html = format_kelly_html(
        KellyResult(
            source_label="Тест",
            win_rate_pct=50.0,
            avg_win_pct=1.0,
            avg_loss_pct=1.0,
            payoff_ratio=1.0,
            expectancy_pct=-0.001,
            full_kelly_pct=0.0,
            half_kelly_pct=0.0,
            quarter_kelly_pct=0.0,
            verdict_ru="Около нуля",
        )
    )
    assert "-0.00%" not in k_html
    assert "0.00%" in k_html

    comp_html = format_compound_html(
        CompoundResult(
            start_rub=100_000.0,
            monthly_pct=0.0,
            months=12,
            final_rub=100_000.0,
            total_profit_rub=0.0,
            total_return_pct=-0.01,
            net_after_ndfl_rub=100_000.0,
            milestones=(),
        )
    )
    assert "-0.0%" not in comp_html
    assert "0.0%" in comp_html


def test_png_cards_zero_safe_smoke() -> None:
    ch = render_ticker_chart_png(
        IntradayChartSeries(
            ticker="SBER",
            instrument_id="SBER_TQBR",
            points=(IntradayPoint("10:00", 300.0), IntradayPoint("10:15", 300.0)),
            last_price=300.0,
            change_pct=-0.001,
            position_side="long",
            position_entry=300.0,
            position_pnl_pct=-0.001,
        )
    )
    assert ch.startswith(b"\x89PNG")

    pulse = compute_market_pulse_data(
        session_label="MAIN_SESSION",
        imoex_change_pct=-0.001,
        rub_change_pct=0.0,
        breadth_ratio=0.5,
        brent_change_pct=-0.001,
        gold_change_pct=-0.001,
        news_sentiments=[],
    )
    assert render_market_pulse_png(pulse).startswith(b"\x89PNG")

    wk = WeeklyScorecardData(
        user_name="Alex",
        period_label="13–19 дек",
        journal_trades=2,
        journal_win_rate_pct=50.0,
        journal_total_pct=-0.001,
        paper_equity_rub=1_000_000.0,
        paper_return_pct=-0.001,
        paper_rank_label="Новичок",
        game_points=10,
        quiz_accuracy_pct=80.0,
        bet_streak=1,
        active_alerts=2,
        watchlist_count=5,
        verdict_line="Тест",
    )
    assert render_weekly_scorecard_png(wk).startswith(b"\x89PNG")
