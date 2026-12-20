"""Batch 86 tests: premarket, intraday pulse, and evening recap broadcast worker hardening."""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import patch

from tinvest_signal_engine.domain.market_regime import (
    EquityRegime,
    FxContourRegime,
    GlobalQuote,
    MarketRegimeSnapshot,
    MoexSessionPhase,
)
from tinvest_signal_engine.domain.signal_llm import NewsArticle
from tinvest_signal_engine.services import (
    evening_recap_worker as erw,
)
from tinvest_signal_engine.services import (
    intraday_pulse_check as ipc,
)
from tinvest_signal_engine.services import (
    premarket_briefing_worker as pbw,
)


def test_premarket_zero_safe_redis_fallback_and_html_escape() -> None:
    q = GlobalQuote(symbol="BZ=F", label_ru="Brent", price=90.5, change_pct=-0.001)
    assert pbw._format_quote_line(q, "fallback") == "Brent: 90.50 (0.00%)"

    class _FailYahoo:
        def fetch_quotes(self):
            raise RuntimeError("429 Too Many Requests")

        def close(self) -> None:
            pass

    class _FakeRegimeStore:
        def __init__(self, _rc) -> None:
            pass

        def load_global_quotes(self):
            return [
                GlobalQuote(symbol="BZ=F", label_ru="Brent", price=90.5, change_pct=-0.001),
                GlobalQuote(symbol="ES=F", label_ru="S&P 500", price=6000.0, change_pct=0.5),
            ]

    class _FakeCal:
        def __init__(self, **_kwargs) -> None:
            pass

        def fetch_events(self, **_kwargs):
            return []

        def close(self) -> None:
            pass

    with (
        patch.object(pbw, "YahooGlobalQuotesAdapter", _FailYahoo),
        patch.object(pbw, "MoexCalendarAdapter", _FakeCal),
        patch.object(
            pbw,
            "_load_overnight_news",
            return_value=(NewsArticle(title="S&P 500 & <M&A> rally", summary="", source="Prime", published_at=""),),
        ),
        patch("tinvest_signal_engine.services.market_pulse.build_redis_client", return_value=object()),
        patch("tinvest_signal_engine.adapters.redis_market_regime.RedisMarketRegimeStore", _FakeRegimeStore),
        patch.object(pbw, "get_global_llm_service", return_value=None),
    ):
        ctx = pbw.build_premarket_context()
        assert ctx.brent_price == 90.5
        out = pbw.run_premarket_briefing(preview=False, send=False, ignore_holiday=True)

    assert out is not None
    assert "-0.00%" not in out
    assert "0.00%" in out
    assert "S&amp;P 500 &amp; &lt;M&amp;A&gt; rally" in out
    assert "<M&A>" not in out


def test_intraday_pulse_survives_yahoo_failure_and_escapes_label() -> None:
    snap = MarketRegimeSnapshot(
        captured_at=datetime(2026, 12, 21, 7, 15, tzinfo=UTC),
        session_phase=MoexSessionPhase.MAIN_OPEN,
        equity_regime=EquityRegime.TREND_UP,
        fx_contour_regime=FxContourRegime.FX_NEUTRAL,
        imoex_change_pct=1.4,
    )

    class _FailYahoo:
        def fetch_quotes(self):
            raise RuntimeError("Yahoo timeout")

        def close(self) -> None:
            pass

    class _FakeRegimeStore:
        def __init__(self, _rc) -> None:
            pass

        def load_global_quotes(self):
            return [GlobalQuote(symbol="BZ=F", label_ru="Brent", price=90.5, change_pct=1.2)]

    with (
        patch.object(ipc, "refresh_market_regime_once", return_value=snap),
        patch.object(ipc, "YahooGlobalQuotesAdapter", _FailYahoo),
        patch.object(ipc, "build_redis_client", return_value=object()),
        patch.object(ipc, "RedisMarketRegimeStore", _FakeRegimeStore),
    ):
        html_msg = ipc.run_intraday_check(label="Post-open <MOEX & FX>", send=False)

    assert html_msg is not None
    assert "<b>Post-open &lt;MOEX &amp; FX&gt;</b>" in html_msg
    assert "<MOEX & FX>" not in html_msg


def test_evening_recap_uses_lookup_moex_record_zero_safe_and_safe_truncation() -> None:
    prices = {
        "SBER_TQBR": {"last": 270.5, "change_pct": -0.01},
        "GAZP_TQBR": {"last": 130.0, "change_pct": 1.2},
    }
    levels = {
        "MXH7_SPBFUT": {"pdh": 226800.0, "pdl": 222875.0},
        "SIH7_SPBFUT": {"pdh": 85233.0, "pdl": 84381.0},
        "GDH7_SPBFUT": {"pdh": 3775.1, "pdl": 3719.1},
        "SBER_TQBR": {"pdh": 274.69, "pdl": 270.0},
    }
    _png, cap = erw.build_evening_recap_payload(
        prices=prices,
        levels=levels,
        news_titles=["Новость 1", "Новость 2"],
        delivered_today=5,
        date_label="19.12.2026",
    )
    assert "MXH7" in cap
    assert "SIH7" in cap
    assert "GDH7" in cap
    assert "SBER" in cap
    assert "-0.0%" not in cap
    assert "0.0%" in cap

    # Safe HTML truncation never splits inside tags
    long_lines = ["<b>Заголовок</b>"] + [f"• <code>ITEM{i}</code> " + ("x" * 180) for i in range(10)]
    truncated = erw._join_html_lines_within_limit(long_lines, limit=1024)
    assert len(truncated) <= 1024
    assert truncated.count("<code>") == truncated.count("</code>")
    assert truncated.count("<b>") == truncated.count("</b>")
