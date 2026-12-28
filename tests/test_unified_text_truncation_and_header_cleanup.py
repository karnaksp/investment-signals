"""Regression tests for unified word-boundary '...' truncation and header cleanup."""

from __future__ import annotations

from datetime import UTC, date, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from tinvest_signal_engine.adapters.telegram_command_replies import _safe_truncate_html
from tinvest_signal_engine.domain.signal_horizon import (
    SwingCandidate,
    format_swing_signal_html,
)
from tinvest_signal_engine.domain.signal_llm import NewsArticle
from tinvest_signal_engine.domain.text_utils import (
    format_display_ticker,
    format_display_tickers_in_text,
    truncate_multiline_ellipsis,
    truncate_text_ellipsis,
)
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.services import premarket_briefing_worker as pbw
from tinvest_signal_engine.signal_locale import (
    build_telegram_html,
    format_plain_alert_ru,
)

TMK_HEADLINE = (
    "ТМК и ПМХ обратились в Минфин за финансовой господдержкой. "
    "Наиболее вероятными мерами поддержки станут рассрочка налоговых платежей"
)
CRYPTO_HEADLINE = (
    "Российские банки и брокеры ожидают от ЦБ новых правил безопасности "
    "для полноценного запуска торговли криптовалютами в следующем году"
)


def test_truncate_text_ellipsis_word_boundary_russian_examples() -> None:
    tmk = truncate_text_ellipsis(TMK_HEADLINE, 110)
    assert len(tmk) <= 110
    assert tmk.endswith("...")
    assert "рассроч" not in tmk
    assert tmk.endswith("станут...")

    crypto = truncate_text_ellipsis(CRYPTO_HEADLINE, 110)
    assert len(crypto) <= 110
    assert crypto.endswith("...")
    assert "криптовал" not in crypto
    assert crypto.endswith("торговли...")


def test_truncate_text_ellipsis_edge_cases() -> None:
    assert truncate_text_ellipsis("Короткий текст", 50) == "Короткий текст"
    assert truncate_text_ellipsis("   много   пробелов  ", 50) == "много пробелов"
    assert truncate_text_ellipsis("abc", 0) == ""
    assert truncate_text_ellipsis("abcdef", 2) == ".."

    dropped_prep = truncate_text_ellipsis(
        "ЦБ считает важным учесть интересы владельцев облигаций при санации застройщика",
        65,
    )
    assert dropped_prep.endswith("облигаций...")
    assert "при..." not in dropped_prep

    long_token = truncate_text_ellipsis("A" * 50, 20)
    assert len(long_token) == 20
    assert long_token.endswith("...")


def test_truncate_multiline_ellipsis_preserves_newlines() -> None:
    text = "Первая строка сигнала\nВторая строка с длинным продолжением про волатильность"
    out = truncate_multiline_ellipsis(text, 45)
    assert "\n" in out
    assert len(out) <= 45
    assert out.endswith("...")
    assert "продолж" not in out


def test_premarket_briefing_primary_sources_use_word_boundary_ellipsis() -> None:
    fake_context = SimpleNamespace(
        trading_date="2026-12-23",
        brent_price=90.4,
        brent_change_pct=-0.2,
        gold_price=3600.0,
        gold_change_pct=0.1,
        asia_sentiment="нейтрально",
        us_futures_sentiment="нейтрально",
        overnight_news=(
            NewsArticle(
                title=TMK_HEADLINE,
                source="TG_NewSmartLab",
                url="https://t.me/newssmartlab/140379",
            ),
            NewsArticle(
                title=CRYPTO_HEADLINE,
                source="TG_NewSmartLab",
                url="https://t.me/newssmartlab/140383",
            ),
        ),
        corporate_events=(),
        macro_events=(),
    )
    fake_llm = MagicMock()
    fake_llm.generate_premarket_briefing.return_value = SimpleNamespace(ok=True)

    with (
        patch.object(pbw, "build_premarket_context", return_value=fake_context),
        patch.object(pbw, "get_global_llm_service", return_value=fake_llm),
        patch.object(pbw, "format_premarket_briefing_html", return_value="<b>Утренний брифинг</b>"),
    ):
        html_out = pbw.run_premarket_briefing(preview=True, today_msk=date(2026, 12, 23))

    assert html_out is not None
    assert "<b>Первоисточники:</b>" in html_out
    assert "рассроч" not in html_out
    assert "криптовал" not in html_out
    assert "станут... <i>(" in html_out
    assert "торговли... <i>(" in html_out


def test_safe_truncate_html_uses_triple_dot_ellipsis() -> None:
    raw = "<b>Заголовок</b>\n" + ("слово " * 30)
    cut = _safe_truncate_html(raw, 80)
    assert len(cut) <= 80
    assert cut.endswith("...")


def test_format_display_ticker_variants() -> None:
    assert format_display_ticker("ETHUSDPERPA") == "ETH/USDPerpa"
    assert format_display_ticker("ETHUSDperpA") == "ETH/USDPerpa"
    assert format_display_ticker("BTCUSDPERPA") == "BTC/USDPerpa"
    assert format_display_ticker("SOLUSDPERPA") == "SOL/USDPerpa"
    assert format_display_ticker("NVDAPERPA") == "NVDAPerpa"
    assert format_display_ticker("ETHUSDF") == "ETH/USDF"
    assert format_display_ticker("USDRUBF") == "USD/RUBF"
    assert format_display_ticker("ROSN") == "ROSN"
    assert format_display_ticker("GDH7") == "GDH7"


def test_format_display_tickers_in_text_preserves_urls_and_is_idempotent() -> None:
    src = (
        "Тройной спред ETHUSDPERPA/ETHUSDF -34 б.п.; "
        "ETHUSDF от OKX +43 б.п. (дальше чем ETHUSDPERPA). "
        "https://www.tbank.ru/invest/futures/ETHUSDF/"
    )
    out = format_display_tickers_in_text(src)
    assert out == (
        "Тройной спред ETH/USDPerpa ↔ ETH/USDF -34 б.п.; "
        "ETH/USDF от OKX +43 б.п. (дальше чем ETH/USDPerpa). "
        "https://www.tbank.ru/invest/futures/ETHUSDF/"
    )
    assert format_display_tickers_in_text(out) == out


def test_triple_spread_card_formats_tickers_and_blank_line_blocks() -> None:
    sig = TriggerSignal(
        signal_id="sig-eth-spread",
        detected_at=datetime(2026, 12, 23, 6, 45, tzinfo=UTC),
        instrument_id="inst-ethusdf",
        ticker="ETHUSDF",
        class_code="SPBFUT",
        alias="ETH",
        source_event_type="trade",
        signal_type="local_crypto_venue_spread_short",
        severity=1,
        metric_value=1526.8,
        baseline_value=1520.0,
        z_score=2.1,
        window_seconds=60.0,
        summary="triple spread",
        payload={
            "direction": "short",
            "trigger_close": 1526.8,
            "target_price": 1523.82,
            "invalidation_price": 1535.66,
            "reason_ru": (
                "Тройной спред ETHUSDPERPA/ETHUSDF -34 б.п.; "
                "ETHUSDF от OKX +43 б.п. (дальше чем ETHUSDPERPA)"
            ),
            "trade_sizing_html": (
                "<b>Сценарий:</b> вход <code>1526.8</code> · стоп <code>1535.66</code> "
                "(-0.58%) · цель <code>1523.82</code> (+0.20%) · <b>R:R 1:0.3</b>"
            ),
            "quality_tier": "low",
            "quality_hint_ru": "Слабый сигнал: возможен рыночный шум, не действовать только по нему.",
        },
    )
    term_url = "https://www.tbank.ru/terminal/?workspace=new_tab&widget_name=CHART_TV&widget_settings=symbolId,ETHUSDF"
    inv_url = "https://www.tbank.ru/invest/futures/ETHUSDF/"

    html_card = build_telegram_html(
        sig,
        {
            "quality_tier": "low",
            "quality_hint_ru": "Слабый сигнал: возможен рыночный шум, не действовать только по нему.",
        },
        ticker_terminal_url=term_url,
        instrument_page_url=inv_url,
    )
    blocks = html_card.split("\n\n")
    assert len(blocks) == 4
    assert "<b>ETH/USDF</b>" in blocks[0]
    assert "symbolId,ETHUSDF" in blocks[0]
    assert "/futures/ETHUSDF/" in blocks[0]
    assert "Тройной спред ETH/USDPerpa ↔ ETH/USDF -34 б.п." in blocks[1]
    assert "(дальше чем ETH/USDPerpa)" in blocks[1]
    assert blocks[2].startswith("<b>Сценарий:</b>")
    assert blocks[3].startswith("Слабый сигнал:")

    plain_card = format_plain_alert_ru(
        sig,
        ticker_terminal_url=term_url,
        instrument_page_url=inv_url,
    )
    plain_blocks = plain_card.split("\n\n")
    assert len(plain_blocks) == 3
    assert plain_blocks[0].startswith("ETH/USDF\nТерминал:")
    assert "ETH/USDPerpa ↔ ETH/USDF" in plain_blocks[1]
    assert plain_blocks[2].startswith("Слабый сигнал:")


def test_swing_card_formats_perpa_ticker_and_spacing() -> None:
    cand = SwingCandidate(
        signal_type="swing_tic_step_momentum_long",
        ticker="ETHUSDPERPA",
        instrument_id="ETHUSDPERPA_SPBDMFUT",
        direction="long",
        entry_low=1510.0,
        entry_high=1520.0,
        entry_mid=1515.0,
        stop_price=1470.0,
        tp1_price=1560.0,
        tp2_price=1610.0,
        risk_reward=2.1,
        confluence_score=4,
        confluence_reasons_ru=("Пробой ступени", "Объём 1.8x"),
        daily_atr_pct=2.4,
        potential_pct=6.27,
        detected_at=datetime(2026, 12, 23, 6, 45, tzinfo=UTC),
        holding_window_ru="3–7 дн.",
        carry_note_ru="Без маржинального процента",
    )
    card = format_swing_signal_html(
        cand,
        ticker_terminal_url="https://www.tbank.ru/terminal/?widget_settings=symbolId,ETHUSDPERPA",
        instrument_page_url="https://www.tbank.ru/invest/futures/ETHUSDPERPA/",
    )
    blocks = card.split("\n\n")
    assert len(blocks) == 4
    assert "<b>ETH/USDPerpa</b></a> · <b>ЛОНГ · Свинг 3–7 дн.</b>" in blocks[0]
    assert "symbolId,ETHUSDPERPA" in blocks[0]
    assert blocks[1].startswith("• <b>Суть:</b>")
    assert "• <b>Вход:</b>" in blocks[2]
    assert "• <b>Цели:</b>" in blocks[2]
    assert "• <b>Стоп:</b>" in blocks[2]
    assert blocks[3].startswith("• <b>Удержание:</b> Без маржинального процента")
