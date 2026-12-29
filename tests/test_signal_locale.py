"""Сигналы: русские подписи, ссылки терминала, обогащение."""

from __future__ import annotations

from datetime import UTC, datetime

from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.signal_enrichment import enrich_signal_for_delivery
from tinvest_signal_engine.signal_interpretation import build_signal_interpretation
from tinvest_signal_engine.signal_locale import (
    build_plain_explanation_ru,
    build_telegram_html,
    format_plain_alert_ru,
    signal_type_ru,
)
from tinvest_signal_engine.sinks import TelegramAlertSink
from tinvest_signal_engine.terminal_links import (
    t_invest_instrument_url,
    t_invest_terminal_open_chart_url,
    t_invest_terminal_search_url,
)


def _signal(**kwargs) -> TriggerSignal:
    defaults = {
        "signal_id": "00000000-0000-4000-8000-000000000001",
        "detected_at": datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC),
        "instrument_id": "inst-1",
        "ticker": "SBER",
        "class_code": "TQBR",
        "alias": "sber",
        "source_event_type": "trade",
        "signal_type": "volume_spike",
        "severity": 2,
        "metric_value": 1200.0,
        "baseline_value": 400.0,
        "z_score": 4.2,
        "window_seconds": 60,
        "summary": "SBER rolling volume hit 1200 vs baseline 400 (z=4.20).",
        "payload": {},
    }
    defaults.update(kwargs)
    return TriggerSignal(**defaults)


def test_signal_type_ru_known_detector_types() -> None:
    assert "Расширение" in signal_type_ru("spread_widening")
    assert "Дисбаланс" in signal_type_ru("orderbook_imbalance")
    assert "OBI" in signal_type_ru("obi_dynamics")
    assert "частоты" in signal_type_ru("trade_rate_spike").lower()


def test_terminal_search_url_deeplink_chart_widget() -> None:
    u = t_invest_terminal_search_url(ticker="GAZP", class_code="TQBR")
    assert "GAZP" in u.upper()
    assert "terminal" in u
    assert "widget_name=CHART_TV" in u
    assert "symbolId%2CGAZP" in u or "symbolId,GAZP" in u


def test_terminal_open_chart_spbfut_preserves_ticker_case() -> None:
    u = t_invest_terminal_open_chart_url(ticker="SiM6", class_code="SPBFUT")
    assert "symbolId%2CSiM6" in u or "symbolId,SiM6" in u


def test_terminal_open_chart_prefers_instrument_uid() -> None:
    u = t_invest_terminal_open_chart_url(
        ticker="SBER", instrument_uid="abc-uid-1", class_code="TQBR"
    )
    assert "instrumentUid" in u
    assert "abc-uid-1" in u
    assert "CHART_TV" in u


def test_enrich_preserves_summary_en_on_repeat() -> None:
    s0 = _signal()
    s1 = enrich_signal_for_delivery(s0)
    assert "Всплеск объёма" in s1.summary
    assert s1.payload.get("summary_en") == s0.summary
    assert "tbank.ru/terminal" in s1.payload.get("telegram_html", "")
    assert "<a href=" in s1.payload.get("telegram_html", "")
    s2 = enrich_signal_for_delivery(s1)
    assert s2.payload.get("summary_en") == s0.summary


def test_price_jump_interpretation_has_signed_percent() -> None:
    s = _signal(
        signal_type="price_jump",
        metric_value=125.0,
        baseline_value=20.0,
        payload={
            "start_price": 100.0,
            "current_price": 101.25,
            "price_change": 1.25,
            "price_change_pct": 1.25,
            "price_direction": "up",
        },
    )
    interp = build_signal_interpretation(s)
    assert interp["direction"] == "up"
    assert "+1,25%" in interp["headline_ru"]
    assert any(f["key"] == "price_change_pct" for f in interp["facts"])


def test_price_jump_without_signed_payload_does_not_guess_direction() -> None:
    s = _signal(
        signal_type="price_jump",
        metric_value=188.0,
        baseline_value=17.82,
        z_score=10.53,
        window_seconds=180,
        payload={},
    )
    interp = build_signal_interpretation(s)
    assert interp["direction"] == "unknown"
    assert "Цена изменилась примерно на 1,88%" in interp["headline_ru"]
    assert "выросла" not in interp["headline_ru"]


def test_telegram_price_jump_uses_interpretation_not_legacy_text() -> None:
    s = _signal(
        signal_type="price_jump",
        metric_value=188.0,
        baseline_value=17.82,
        z_score=10.53,
        window_seconds=180,
        payload={
            "start_price": 100.0,
            "current_price": 101.88,
            "price_change": 1.88,
            "price_change_pct": 1.88,
            "price_direction": "up",
        },
    )
    html = build_telegram_html(
        s,
        {"quality_score": 97, "quality_tier_ru": "высокая", "quality_hint_ru": "x"},
        ticker_terminal_url="https://example.test/chart",
        instrument_page_url="https://example.test/instrument",
    )
    assert "Цена выросла на +1,88%" in html
    assert "Диапазон движения цены" not in html


def test_telegram_alert_has_compact_owner_facing_format() -> None:
    signal = _signal(
        ticker="ROSN",
        class_code="TQBR",
        signal_type="volume_spike",
        severity=3,
        metric_value=157_300.0,
        baseline_value=11_530.0,
        z_score=8.01,
        window_seconds=180,
        payload={
            "window_lots": 157_300.0,
            "window_units": 157_300.0,
            "window_notional": 52_920_000.0,
        },
    )
    quality = {
        "quality_score": 97,
        "quality_tier_ru": "высокая",
        "quality_hint_ru": (
            "Сильное отклонение и/или редкий паттерн — приоритет просмотра."
        ),
    }

    message = build_telegram_html(
        signal,
        quality,
        ticker_terminal_url="https://example.test/chart",
        instrument_page_url="https://example.test/instrument",
    )

    assert message == (
        '<a href="https://example.test/chart"><b>ROSN</b></a> · <b>Всплеск объёма</b>\n'
        '<b>Терминал:</b> <a href="https://www.tbank.ru/terminal/">'
        'tbank.ru/terminal</a> · <a href="https://example.test/instrument">'
        "карточка инструмента</a>\n\n"
        "Объём за 180 с: 157,3 тыс лотов, оборот ≈ 52,92 млн ₽ "
        "(x13,64 к базе)."
    )
    for removed in (
        "Тип:",
        "(TQBR)",
        "volume_spike",
        "Оценка:",
        "97/100",
        "Серьёзность:",
        "|z|=",
        "шт.",
        "Всплеск объёма — ROSN",
        "Сильное отклонение",
        "• Мир:",
    ):
        assert removed not in message


def test_variant2_structured_intraday_card_without_world_line() -> None:
    from tinvest_signal_engine.domain.signal_llm import (
        LlmAnalysisResult,
        NewsArticle,
        format_llm_analysis_html,
    )

    result = LlmAnalysisResult(
        has_catalyst=True,
        catalyst_summary="Золото опустилось ниже $3600 впервые с начала декабря",
        reaction_type="NEWS_CATALYST",
        trade_bias="LONG",
        suggested_action="WATCH_CONFIRMATION",
        risk_factor="Повышенная внутридневная волатильность; контролируйте стоп и проскальзывание.",
        invalidation_level="По уровню отмены в карточке сигнала.",
        market_context_summary=(
            "Тренд вверх · Основная сессия · Рубль укрепляется — "
            "Направленный день вверх: приоритет сигналам по тренду."
        ),
        orderflow_interpretation="импульс +0.24%, дельта +1424",
    )
    news_items = (
        NewsArticle(
            title="Золото опустилось ниже $3600 впервые с начала декабря",
            source="TASS",
            url="https://tass.ru/ekonomika/28442889",
        ),
    )
    llm_html = format_llm_analysis_html(result, news_items=news_items)
    sig = _signal(
        ticker="GDH7",
        class_code="SPBFUT",
        signal_type="volume_spike",
        payload={
            "window_notional": 1_060_000_000.0,
            "global_venue_context_ru": "Мир: COMEX GC1! 3 608.6 (-0.75%) · SHFE -0.71% · XAUT 3 603.8",
            "llm_analysis": result.to_dict(),
            "llm_analysis_html": llm_html,
        },
    )
    card = build_telegram_html(
        sig,
        {"quality_tier": "high", "quality_hint_ru": "Сильное отклонение и/или редкий паттерн — приоритет просмотра."},
        ticker_terminal_url="https://example.test/gdh7",
        instrument_page_url="https://example.test/gdh7-inst",
    )
    lines = card.splitlines()
    assert lines[0] == '<a href="https://example.test/gdh7"><b>GDH7</b></a> · <b>Всплеск объёма</b>'
    assert lines[1].startswith("<b>Терминал:</b>")
    assert "• <b>Поток:</b> импульс +0.24%, дельта +1424" in card
    assert "• <b>Фон:</b> тренд вверх · основная сессия · рубль укрепляется" in card
    assert "• <b>Причины:</b> Золото опустилось ниже $3600" in card
    assert "• <b>Поток:</b> импульс +0.24%, дельта +1424\n\n• <b>Фон:</b>" in card
    assert "https://tass.ru/ekonomika/28442889" in card
    for banned in (
        "• Мир:",
        "COMEX",
        "Анализ катализатора",
        "WATCH_CONFIRMATION",
        "ждём подтверждения",
        "LONG",
        "Сильное отклонение",
        "Направленный день вверх",
        "По уровню отмены в карточке сигнала",
        "Повышенная внутридневная волатильность",
    ):
        assert banned not in card


def test_neutral_watch_confirmation_omits_wait_suffix() -> None:
    from tinvest_signal_engine.domain.signal_llm import format_llm_verdict_ru
    from tinvest_signal_engine.signal_locale import format_plain_alert_ru

    assert format_llm_verdict_ru("NEUTRAL", "WATCH_CONFIRMATION") == "НЕЙТРАЛЬНО"
    assert format_llm_verdict_ru("LONG", "WAIT_CONFIRMATION") == "ЛОНГ"
    assert format_llm_verdict_ru("SHORT", "WAIT") == "ШОРТ"
    assert format_llm_verdict_ru("", "WATCH_CONFIRMATION") == ""
    assert format_llm_verdict_ru("LONG", "BUY_MOMENTUM") == "ЛОНГ · по импульсу"

    sig = _signal(
        ticker="CRH7",
        class_code="SPBFUT",
        signal_type="confirmed_impulse_long",
        payload={
            "window_notional": 250_000_000.0,
            "llm_analysis": {
                "trade_bias": "NEUTRAL",
                "suggested_action": "WATCH_CONFIRMATION",
            },
        },
    )
    html_card = build_telegram_html(
        sig,
        {"quality_tier": "medium"},
        ticker_terminal_url="https://example.test/crh7",
        instrument_page_url="https://example.test/crh7-inst",
    )
    assert html_card.splitlines()[0] == '<a href="https://example.test/crh7"><b>CRH7</b></a> · <b>НЕЙТРАЛЬНО</b>'
    assert "ждём подтверждения" not in html_card

    plain_card = format_plain_alert_ru(
        sig,
        ticker_terminal_url="https://example.test/crh7",
        instrument_page_url="https://example.test/crh7-inst",
    )
    assert plain_card.splitlines()[0] == "CRH7 · НЕЙТРАЛЬНО"
    assert "ждём подтверждения" not in plain_card

    # Volatility/activity detectors never show directional ЛОНГ/ШОРТ in header
    vol_sig = _signal(
        ticker="SVH7",
        class_code="SPBFUT",
        signal_type="volume_spike",
        payload={
            "window_notional": 223_080_000.0,
            "llm_analysis": {
                "trade_bias": "SHORT",
                "suggested_action": "SELL_MOMENTUM",
            },
        },
    )
    vol_html = build_telegram_html(
        vol_sig,
        {"quality_tier": "medium"},
        ticker_terminal_url="https://example.test/svh7",
        instrument_page_url="https://example.test/svh7-inst",
    )
    assert vol_html.splitlines()[0] == '<a href="https://example.test/svh7"><b>SVH7</b></a> · <b>Всплеск объёма</b>'
    assert "ШОРТ" not in vol_html.splitlines()[0]
    assert "ЛОНГ" not in vol_html.splitlines()[0]
    vol_plain = format_plain_alert_ru(
        vol_sig,
        ticker_terminal_url="https://example.test/svh7",
        instrument_page_url="https://example.test/svh7-inst",
    )
    assert vol_plain.splitlines()[0] == "SVH7 · Всплеск объёма"


def test_aggressive_trade_burst_compact_format_hides_noise_stats() -> None:
    weak_sig = _signal(
        ticker="CRH7",
        class_code="SPBFUT",
        signal_type="aggressive_trade_burst",
        payload={
            "print_count": 50,
            "window_ms": 500,
            "direction": "down",
            "notional_estimate": 190_800_000.0,
            "pattern_confidence_ru": "📊 Винрейт: 100%",
        },
    )
    html_out = build_telegram_html(
        weak_sig,
        {
            "quality_tier": "low",
            "quality_hint_ru": "Слабый сигнал: возможен рыночный шум, не действовать только по нему.",
        },
        ticker_terminal_url="https://example.test/chart",
        instrument_page_url="https://example.test/instrument",
    )
    blocks = html_out.split("\n\n")
    assert len(blocks) == 3
    header_lines = blocks[0].splitlines()
    assert header_lines[0] == '<a href="https://example.test/chart"><b>CRH7</b></a> · <b>Пачка агрессивных сделок</b>'
    assert header_lines[1].startswith("<b>Терминал:</b>")
    assert blocks[1].startswith("Пачка агрессивных")
    assert blocks[2] == "Слабый сигнал: возможен рыночный шум, не действовать только по нему."
    for banned in ("Тип:", "История 14д", "Статистика:", "Винрейт:", "Старший горизонт:"):
        assert banned not in html_out

    dir_sig = _signal(
        ticker="SBER",
        class_code="TQBR",
        signal_type="bull_trap_short",
        payload={
            "pattern_confidence_ru": "📊 Винрейт: 62%",
            "cluster_annotation_ru": "🔗 Кластер «индекс»: также сработали MXH7",
        },
    )
    dir_html = build_telegram_html(
        dir_sig,
        {"quality_tier": "high", "quality_hint_ru": "Сильное отклонение."},
        ticker_terminal_url="https://example.test/chart",
        instrument_page_url="https://example.test/instrument",
    )
    assert "📊 <b>Винрейт:</b> 62%" in dir_html
    assert "🔗 <b>Кластер «индекс»:</b> также сработали MXH7" in dir_html
    assert "Тип:" not in dir_html

    # Non-suffix medium/high quality anomaly signals also show win rate
    vol_sig = _signal(
        ticker="SVH7",
        class_code="SPBFUT",
        signal_type="volume_spike",
        payload={"pattern_confidence_ru": "📊 Винрейт: 58%"},
    )
    vol_html = build_telegram_html(
        vol_sig,
        {"quality_tier": "high"},
        ticker_terminal_url="https://example.test/svh7",
        instrument_page_url="https://example.test/svh7-inst",
    )
    assert "📊 <b>Винрейт:</b> 58%" in vol_html

    # Morning retracement card shows win rate from historical_target_probability
    ret_sig = _signal(
        ticker="SBER",
        class_code="TQBR",
        signal_type="morning_retracement_recommendation",
        payload={
            "expected_direction": "up",
            "target_probability": 0.72,
            "non_loss_probability": 0.81,
            "historical_target_probability": 0.68,
            "historical_non_loss_probability": 0.79,
            "historical_target_probability_lower": 0.60,
            "entry_reference_price": 270.0,
            "target_price": 272.0,
            "initial_stop_price": 268.0,
            "break_even_trigger_price": 271.0,
            "evidence_sample_count": 25,
        },
    )
    ret_html = build_telegram_html(
        ret_sig,
        {"quality_tier": "high"},
        ticker_terminal_url="https://example.test/sber",
        instrument_page_url="https://example.test/sber-inst",
    )
    assert "📊 <b>Винрейт:</b> 68,0%" in ret_html


def test_plain_telegram_fallback_is_compact_too() -> None:
    signal = enrich_signal_for_delivery(
        _signal(
            ticker="ROSN",
            class_code="TQBR",
            signal_type="volume_spike",
            payload={"window_notional": 52_920_000.0},
        )
    )

    message = format_plain_alert_ru(
        signal,
        ticker_terminal_url="https://example.test/chart",
        instrument_page_url="https://example.test/instrument",
    )

    assert message.startswith("ROSN · Всплеск объёма\nТерминал:")
    assert "Тип:" not in message
    assert "(TQBR)" not in message
    assert "volume_spike" not in message
    assert "Оценка:" not in message
    assert "Серьёзность:" not in message
    assert "rolling volume" not in message


def test_telegram_sink_replaces_stale_preformatted_message() -> None:
    class _Response:
        status_code = 200
        text = ""

        @staticmethod
        def json() -> dict[str, bool]:
            return {"ok": True}

        @staticmethod
        def raise_for_status() -> None:
            return None

    class _Client:
        def __init__(self) -> None:
            self.payload: dict[str, object] = {}

        def post(self, _url: str, *, json: dict[str, object]) -> _Response:
            self.payload = json
            return _Response()

    client = _Client()
    sink = TelegramAlertSink(
        bot_token="token",
        chat_id="chat",
        client=client,
    )
    signal = _signal(
        payload={
            "telegram_html": "СТАРЫЙ МНОГОСЛОВНЫЙ ШАБЛОН",
            "window_notional": 52_920_000.0,
        }
    )

    sink.send(signal)

    delivered = str(client.payload["text"])
    assert "СТАРЫЙ МНОГОСЛОВНЫЙ ШАБЛОН" not in delivered
    assert "Тип:" not in delivered
    assert "Терминал:" in delivered
    assert "Объём за 60 с:" in delivered
    assert "Старший горизонт:" not in delivered
    assert "Оценка:" not in delivered


def test_volume_spike_interpretation_has_notional() -> None:
    s = _signal(
        signal_type="volume_spike",
        metric_value=1200.0,
        baseline_value=300.0,
        payload={
            "window_lots": 1200.0,
            "window_units": 12000.0,
            "window_notional": 3_420_000.0,
            "last_price": 285.0,
            "lot": 10,
        },
    )
    interp = build_signal_interpretation(s)
    assert "Оборот" in {f["label"] for f in interp["facts"]}
    assert "₽" in interp["headline_ru"]


def test_volume_spike_interpretation_with_delta_and_price_change() -> None:
    s = _signal(
        signal_type="volume_spike",
        metric_value=24800.0,
        baseline_value=1420.0,
        payload={
            "window_lots": 24800.0,
            "window_units": 24800.0,
            "window_notional": 648_470_000.0,
            "last_price": 3.22,
            "signed_delta_qty": -12600.0,
            "price_change_bps": -35.0,
        },
    )
    interp = build_signal_interpretation(s)
    labels = {f["label"] for f in interp["facts"]}
    assert "Дельта" in labels
    assert "Изм. цены" in labels
    assert interp["direction"] == "down"


def test_enrichment_adds_structured_interpretation() -> None:
    s = _signal(
        signal_type="price_jump",
        payload={
            "start_price": 100.0,
            "current_price": 98.0,
            "price_change": -2.0,
            "price_change_pct": -2.0,
            "price_direction": "down",
        },
    )
    out = enrich_signal_for_delivery(s)
    interp = out.payload.get("interpretation")
    assert isinstance(interp, dict)
    assert interp.get("direction") == "down"
    assert out.payload.get("interpretation_ru") == interp.get("headline_ru")


def test_spoofing_explanation_ask_not_bid() -> None:
    s = _signal(
        signal_type="orderbook_spoofing_ask_pull",
        summary="x",
        z_score=0.0,
    )
    text = build_plain_explanation_ru(s)
    assert "аска" in text
    assert "бида" not in text


def test_morning_retracement_telegram_shows_direction_probability_and_target() -> None:
    signal = _signal(
        signal_type="morning_retracement_recommendation",
        metric_value=0.73,
        baseline_value=0.65,
        payload={
            "expected_direction": "down",
            "entry_reference_price": 102.0,
            "target_price": 101.0,
            "initial_stop_price": 102.8,
            "break_even_trigger_price": 101.35,
            "expected_hit_at": "2026-07-28T08:20:00+03:00",
            "expected_hit_window_start": "2026-07-28T08:00:00+03:00",
            "expected_hit_window_end": "2026-07-28T09:10:00+03:00",
            "deadline_at": "2026-07-28T11:00:00+03:00",
            "model_probability": 0.73,
            "target_probability": 0.73,
            "non_loss_probability": 0.81,
            "target_fraction": 0.25,
            "historical_target_probability": 0.72,
            "historical_target_probability_lower": 0.58,
            "historical_non_loss_probability": 0.78,
            "evidence_sample_count": 72,
        },
    )

    html = build_telegram_html(
        signal,
        {
            "quality_score": 73,
            "quality_tier_ru": "исследовательская",
            "quality_hint_ru": "Вероятность рассчитана моделью события.",
        },
        ticker_terminal_url="https://example.test/chart",
        instrument_page_url="https://example.test/instrument",
    )

    assert "ВОЗВРАТ ВНИЗ" in html
    assert "73,0%" in html
    assert "81,0%" in html
    assert "R25" in html
    assert "101" in html
    assert "не гарантирует" in html


def test_instrument_url_tqbr() -> None:
    u = t_invest_instrument_url(ticker="SBER", class_code="TQBR")
    assert "SBER" in u
    assert "stocks" in u


def test_realtime_rollout_interpretations_are_specific() -> None:
    impulse = build_signal_interpretation(
        _signal(
            signal_type="confirmed_impulse_long",
            metric_value=6,
            payload={
                "direction": "long",
                "price_change_bps": 18.0,
                "signed_delta_qty": 25.0,
                "score": 6,
                "max_score": 7,
            },
        )
    )
    vacuum = build_signal_interpretation(
        _signal(
            signal_type="liquidity_vacuum",
            metric_value=0.75,
            source_event_type="orderbook",
            payload={
                "depth_drop_ratio": 0.75,
                "spread_bps": 12.0,
                "weaker_side": "bid",
            },
        )
    )
    positioning = build_signal_interpretation(
        _signal(
            signal_type="futures_positioning",
            metric_value=50,
            source_event_type="open_interest",
            payload={
                "regime": "long_build",
                "direction": "long",
                "open_interest_delta": 50,
                "price_change_bps": 10,
            },
        )
    )

    assert "Подтверждённый импульс" in impulse["headline_ru"]
    assert "Глубина стакана" in vacuum["headline_ru"]
    assert "набор длинных позиций" in positioning["headline_ru"]
