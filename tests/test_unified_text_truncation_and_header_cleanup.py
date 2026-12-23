"""Regression tests for unified word-boundary '...' truncation and header cleanup."""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from tinvest_signal_engine.adapters.telegram_command_replies import _safe_truncate_html
from tinvest_signal_engine.domain.signal_llm import NewsArticle
from tinvest_signal_engine.domain.text_utils import (
    truncate_multiline_ellipsis,
    truncate_text_ellipsis,
)
from tinvest_signal_engine.services import premarket_briefing_worker as pbw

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
