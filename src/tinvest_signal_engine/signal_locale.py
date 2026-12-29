"""Русские подписи для доставки сигналов (мессенджеры, админка)."""

from __future__ import annotations

import html
from datetime import datetime
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from .domain.pattern_adaptation import is_volatility_context_detector
from .domain.signal_llm import format_llm_verdict_ru
from .domain.text_utils import format_display_ticker, format_display_tickers_in_text
from .signal_interpretation import build_signal_interpretation
from .terminal_links import t_invest_web_terminal_url

if TYPE_CHECKING:
    from .models import TriggerSignal

_MOSCOW = ZoneInfo("Europe/Moscow")
_SIGNAL_TYPE_RU: dict[str, str] = {
    "daily_futures_position_report": "Позиции игроков",
    "market_session_open": "Начало торговой сессии",
    "market_session_close": "Закрытие торговой сессии",
    "market_session_break_start": "Перерыв в торгах",
    "market_session_break_end": "Возобновление торгов",
    # Имена из detector_core.py и исторические алиасы
    "volume_spike": "Всплеск объёма",
    "trade_rate_spike": "Всплеск частоты сделок",
    "trade_count_spike": "Всплеск числа сделок",
    "price_jump": "Сильное движение цены",
    "confirmed_impulse_long": "Подтверждённый импульс вверх",
    "confirmed_impulse_short": "Подтверждённый импульс вниз",
    "bull_trap_short": "Ложный пробой вверх со сливом (шорт)",
    "bear_trap_long": "Ложный пробой вниз с выкупом (лонг)",
    "absorption_pinbar_long": "Лимитное поглощение на дне (пинбар, лонг)",
    "absorption_pinbar_short": "Лимитное поглощение на пике (пинбар, шорт)",
    "ib_sweep_long": "Ложный вынос дна утреннего баланса (лонг)",
    "ib_sweep_short": "Ложный вынос верха утреннего баланса (шорт)",
    "impulse_shelf_long": "Импульс и плоская полка: добой вверх (лонг)",
    "impulse_shelf_short": "Импульс и плоская полка: добой вниз (шорт)",
    "oi_squeeze_breakout_long": "Пробой сжатия на росте ОИ (лонг)",
    "oi_squeeze_breakout_short": "Пробой сжатия на росте ОИ (шорт)",
    "cross_metal_lead_lag_long": "Поводырь Золото→Металл: догон вверх (лонг)",
    "cross_metal_lead_lag_short": "Поводырь Золото→Металл: догон вниз (шорт)",
    "us_judas_long": "Ложный вынос на открытии США (лонг)",
    "us_judas_short": "Ложный вынос на открытии США (шорт)",
    "pdl_sweep_long": "Снятие стопов за минимумом предыдущего дня (лонг)",
    "pdh_sweep_short": "Снятие стопов за максимумом предыдущего дня (шорт)",
    "trapped_aggressor_long": "Запертый продавец на низах: поглощение (лонг)",
    "trapped_aggressor_short": "Запертый покупатель на хаях: поглощение (шорт)",
    "fvg_retest_long": "Ретест имбаланса FVG по тренду (лонг)",
    "fvg_retest_short": "Ретест имбаланса FVG по тренду (шорт)",
    "price_move_spike": "Резкое движение цены",
    "spread_widening": "Расширение спреда",
    "spread_spike": "Расширение спреда",
    "liquidity_vacuum": "Вакуум ликвидности",
    "orderbook_imbalance": "Дисбаланс стакана",
    "imbalance_spike": "Дисбаланс стакана",
    "obi_dynamics": "Скачок индикатора OBI",
    "obi_delta_spike": "Скачок дельты OBI",
    "trading_status_changed": "Смена торгового статуса",
    "microstructure_combo_long": "Комбо микроструктуры (лонг)",
    "microstructure_combo_short": "Комбо микроструктуры (шорт)",
    "orderbook_spoofing_bid_pull": "Спуфинг стакана (снятие бида)",
    "orderbook_spoofing_ask_pull": "Спуфинг стакана (снятие аска)",
    "aggressive_trade_burst": "Пачка агрессивных сделок",
    "lead_lag_divergence": "Расхождение lead–lag",
    "market_access_changed": "Изменение доступности заявок",
    "orderbook_snapshot_inconsistent": "Несогласованный снимок стакана",
    "price_near_limit_band": "Близко к лимиту цены дня",
    "open_interest_spike": "Всплеск открытого интереса",
    "futures_positioning": "Изменение позиций во фьючерсе",
    "calendar_spread_dislocation": "Аномалия календарного спреда",
    "roll_migration_anomaly": "Необычный перенос позиций",
    "futures_curve_kink": "Излом фьючерсной кривой",
    "term_premium_shock": "Скачок премии за срок",
    "futures_basis_momentum": "Расхождение динамики сроков",
    "candle_range_spike": "Широкий диапазон свечи",
    "bond_maturity_convergence": "Схождение облигации к номиналу",
    "morning_retracement_recommendation": "Вероятный утренний возврат цены",
    "gold_miner_catchup_long": "Догон золотодобытчиков за золотом (лонг)",
    "gold_miner_catchup_short": "Отыгрыш падения золота в акциях (шорт)",
    "energy_fx_exporter_catchup_long": "Догон экспортёров за сырьём/валютой (лонг)",
    "energy_fx_exporter_catchup_short": "Снижение экспортёров за сырьём/валютой (шорт)",
    "evening_thin_dislocation_short": "Выброс вверх на тонкой вечёрке (шорт)",
    "evening_thin_dislocation_long": "Пролив вниз на тонкой вечёрке (лонг)",
    "vwap_trend_pullback_short": "Откат к VWAP в нисходящем тренде (шорт)",
    "prev_day_dump_open_bounce_long": "Отскок на открытии после пролива (лонг)",
    "prev_day_pump_open_fade_short": "Откат на открытии после роста (шорт)",
    "oi_short_squeeze_fade_short": "Выдыхание шорт-сквиза на падении ОИ (шорт)",
    "global_crypto_lead_lag_long": "Крипто OKX → MOEX/Neo: догон вверх (лонг)",
    "global_crypto_lead_lag_short": "Крипто OKX → MOEX/Neo: догон вниз (шорт)",
    "us_close_anchor_reversion_long": "Возврат Neo к якорю США (лонг)",
    "us_close_anchor_reversion_short": "Возврат Neo к якорю США (шорт)",
    "global_metal_anchor_divergence_long": "Расхождение металла Global → MOEX (лонг)",
    "global_metal_anchor_divergence_short": "Расхождение металла Global → MOEX (шорт)",
    "neo_basis_zscore_reversion_long": "Отклонение базиса Neo ниже нормы Z-score (лонг)",
    "neo_basis_zscore_reversion_short": "Отклонение базиса Neo выше нормы Z-score (шорт)",
    "local_crypto_venue_spread_long": "Тройной спред OKX/Neo/MOEX крипто (лонг)",
    "local_crypto_venue_spread_short": "Тройной спред OKX/Neo/MOEX крипто (шорт)",
    "okx_funding_crowding_fade_long": "Разгрузка шортов OKX по фандингу (лонг)",
    "okx_funding_crowding_fade_short": "Разгрузка лонгов OKX по фандингу (шорт)",
    "synthetic_rub_metal_parity_long": "Синтетика рублёвого золота/серебра ниже паритета (лонг)",
    "synthetic_rub_metal_parity_short": "Синтетика рублёвого золота/серебра выше паритета (шорт)",
    "us_premarket_neo_lead_lag_long": "Премаркет США → Neo: догон вверх (лонг)",
    "us_premarket_neo_lead_lag_short": "Премаркет США → Neo: догон вниз (шорт)",
    "us_cash_open_convergence_long": "Открытие США: сведение к VWAP/кэшу (лонг)",
    "us_cash_open_convergence_short": "Открытие США: сведение к VWAP/кэшу (шорт)",
    "asia_eu_handover_long": "Эстафета Азия/ЕС → MOEX (лонг)",
    "asia_eu_handover_short": "Эстафета Азия/ЕС → MOEX (шорт)",
    "post_clearing_us_catchup_long": "После клиринга: догон за миром (лонг)",
    "post_clearing_us_catchup_short": "После клиринга: догон за миром (шорт)",
    "weekend_neo_anchor_fade_long": "Выходной дрейф Neo ниже якоря США (лонг)",
    "weekend_neo_anchor_fade_short": "Выходной дрейф Neo выше якоря США (шорт)",
}


def signal_type_ru(signal_type: str) -> str:
    if signal_type in _SIGNAL_TYPE_RU:
        return _SIGNAL_TYPE_RU[signal_type]
    human = signal_type.replace("_", " ").strip()
    return human or signal_type


def _severity_ru(sev: int) -> str:
    if sev >= 3:
        return "высокая"
    if sev == 2:
        return "средняя"
    return "низкая"


def build_plain_explanation_ru(signal: TriggerSignal) -> str:
    """Короткое объяснение «что случилось» без английского жаргона в заголовке."""
    interpretation = build_signal_interpretation(signal)
    headline = interpretation.get("headline_ru")
    if isinstance(headline, str) and headline.strip():
        return headline.strip()

    st = signal.signal_type
    p = signal.payload or {}
    z = abs(float(signal.z_score))
    win = int(signal.window_seconds)

    if st == "morning_retracement_recommendation":
        direction = "вверх" if p.get("expected_direction") == "up" else "вниз"
        probability = _percent_ru(p.get("model_probability"))
        target = float(p.get("target_price") or 0.0)
        deadline = _time_ru(p.get("deadline_at"))
        return (
            f"Модель оценивает вероятность возврата {direction} к уровню "
            f"{target:g} в {probability}. Расчётный срок — не позже "
            f"{deadline}; это исследовательская рекомендация, а не гарантия."
        )
    if st == "trading_status_changed":
        prev = str(p.get("previous_status", "—"))
        cur = str(p.get("current_status", "—"))
        return (
            f"У инструмента сменился торговый статус биржи: было «{prev}», стало «{cur}». "
            "Имеет смысл проверить доступность заявок и ликвидность."
        )
    if st == "volume_spike":
        return (
            f"Суммарный объём сделок за окно ~{win} с сильно выше недавней нормы "
            f"(статистически |z|≈{z:.1f}): возможен всплеск активности или крупные пачки."
        )
    if st == "trade_rate_spike":
        return (
            f"Число сделок за ~{win} с заметно выше обычного (|z|≈{z:.1f}): "
            "часто это всплеск «тика» или алгоритмическая активность."
        )
    if st == "price_jump":
        return (
            f"Диапазон движения цены за ~{win} с выбивается из недавней волатильности "
            f"(|z|≈{z:.1f}): резкий сдвиг котировок относительно базы."
        )
    if st in {"confirmed_impulse_long", "confirmed_impulse_short"}:
        direction = "вверх" if st.endswith("long") else "вниз"
        delta = float(p.get("signed_delta_qty") or 0.0)
        return (
            f"Движение цены {direction} подтверждено повышенной торговой активностью "
            f"и согласованной дельтой агрессивных сделок ({delta:.1f} лота)."
        )
    if st == "spread_widening":
        return (
            f"Спред bid/ask в базисных пунктах за окно ~{win} с вырос относительно нормы "
            f"(|z|≈{z:.1f}): ликвидность на лучших ценах могла ухудшиться."
        )
    if st == "liquidity_vacuum":
        drop = float(p.get("depth_drop_ratio") or 0.0) * 100.0
        side = str(p.get("weaker_side") or "both")
        return (
            f"Глубина верхних уровней стакана сократилась примерно на {drop:.0f}% "
            f"одновременно с аномальным расширением спреда; слабая сторона: {side}."
        )
    if st == "orderbook_imbalance":
        return (
            f"Доля объёма на одной стороне стакана (относительный дисбаланс) за ~{win} с "
            f"аномальна (|z|≈{z:.1f}): перекос спроса/предложения в глубине книги."
        )
    if st == "obi_dynamics":
        return (
            f"Индикатор OBI (дисбаланс верхних уровней) резко изменился за ~{win} с "
            f"(|z|≈{z:.1f}): быстрый сдвиг давления в стакане."
        )
    if st in {"orderbook_spoofing_bid_pull", "orderbook_spoofing_ask_pull"}:
        side = "бида" if st == "orderbook_spoofing_bid_pull" else "аска"
        return (
            f"Крупная «стена» на стороне {side} заметно истончилась за короткое время "
            "при относительно малом движении mid — типичный признак спуфинга/снятия ликвидности "
            "(см. детали в payload)."
        )
    if st == "aggressive_trade_burst":
        d = str(p.get("direction", "")).lower()
        dr = (
            "покупок"
            if d == "buy"
            else "продаж"
            if d == "sell"
            else d or "одной стороны"
        )
        n = int(p.get("print_count") or signal.metric_value)
        return (
            f"За короткое окно зафиксирована плотная серия сделок в сторону {dr} "
            f"({n} тиков): агрессивный поток одного направления."
        )
    if st == "futures_positioning":
        regime_labels = {
            "long_build": "набор длинных позиций",
            "short_build": "набор коротких позиций",
            "short_covering": "закрытие коротких позиций",
            "long_liquidation": "закрытие длинных позиций",
        }
        regime = regime_labels.get(str(p.get("regime")), "смена позиционирования")
        return (
            f"Цена и открытый интерес указывают на режим «{regime}»: "
            f"изменение OI {float(p.get('open_interest_delta') or 0.0):+.0f}, "
            f"цена {float(p.get('price_change_bps') or 0.0):+.1f} bps."
        )
    if st in {"microstructure_combo_long", "microstructure_combo_short"}:
        bias = "лонговая" if "long" in st else "шортовая"
        cd = p.get("combo_detail") if isinstance(p.get("combo_detail"), dict) else {}
        pa = (
            cd.get("points_awarded")
            if isinstance(cd.get("points_awarded"), dict)
            else {}
        )
        bits = []
        if pa.get("spread"):
            bits.append("спред")
        if pa.get("tick_rate"):
            bits.append("частота сделок")
        if pa.get("imbalance_long") or pa.get("imbalance_short"):
            bits.append("перекос стакана")
        if pa.get("delta_long") or pa.get("delta_short"):
            bits.append("агрессивная дельта")
        tail = ", ".join(bits) if bits else "см. combo_detail в payload"
        return (
            f"Совпало несколько микроструктурных признаков ({bias} комбинация): {tail} "
            f"в окне свежести {cd.get('freshness_seconds', '?')} с."
        )
    if st == "lead_lag_divergence":
        leader = str(p.get("leader_instrument_id", ""))[:12]
        suf = f" (лидер: {leader})" if leader else ""
        return (
            "Лидер в паре сильно пошёл в цене, а этот инструмент почти не отреагировал "
            "в том же окне — возможное запаздывание или расхождение корреляции." + suf
        )
    # Универсальный fallback
    return (
        f"Сработал детектор «{signal_type_ru(st)}»: метрика заметно отклонилась от базы "
        f"в окне ~{win} с (|z|≈{z:.1f}). Сверьте с лентой сделок и стаканом."
    )


def build_summary_ru(signal: TriggerSignal, quality: dict) -> str:
    """Многострочное описание на русском для БД и логов."""
    expl = build_plain_explanation_ru(signal)
    lines = [
        f"{signal_type_ru(signal.signal_type)} — {signal.ticker} ({signal.class_code}).",
        expl,
        f"Серьёзность: {_severity_ru(int(signal.severity))} (уровень {signal.severity}). "
        f"|z|={abs(signal.z_score):.2f}, метрика={signal.metric_value:.4g}, "
        f"база={signal.baseline_value:.4g}, окно {signal.window_seconds} с.",
        f"Оценка полезности: {quality['quality_score']}/100 "
        f"({quality['quality_tier_ru']}). {quality['quality_hint_ru']}",
    ]
    return "\n".join(lines)


def build_telegram_html(
    signal: TriggerSignal,
    quality: dict,
    *,
    ticker_terminal_url: str,
    instrument_page_url: str,
) -> str:
    """HTML для Telegram: тикер ведёт в веб-терминал, отдельно — карточка инструмента."""
    t_esc = html.escape(format_display_ticker(signal.ticker))
    type_ru = html.escape(signal_type_ru(signal.signal_type))
    interpretation = build_signal_interpretation(signal)
    detail_raw = str(interpretation.get("headline_ru") or "").strip()
    detail = html.escape(format_display_tickers_in_text(detail_raw))
    hint = html.escape(str(quality.get("quality_hint_ru") or "").strip())
    term_href = html.escape(ticker_terminal_url, quote=True)
    inv_href = html.escape(instrument_page_url, quote=True)
    wterm = html.escape(t_invest_web_terminal_url(), quote=True)
    if signal.signal_type == "bond_maturity_convergence":
        p_bond = signal.payload or {}
        alias_raw = str(signal.alias or "").strip()
        ticker_raw = str(signal.ticker or "").strip()
        title_esc = html.escape(alias_raw or ticker_raw)
        ticker_esc = html.escape(ticker_raw)
        direction = str(p_bond.get("price_direction") or "").strip().lower()
        is_up = direction == "up"
        dir_badge = "ЛОНГ К НОМИНАЛУ" if is_up else "ВЫШЕ НОМИНАЛА"
        wr_pct = _percent_ru(p_bond.get("historical_success_rate"))
        wilson_pct = _percent_ru(p_bond.get("historical_wilson_lower_bound"))
        obs_cnt = int(p_bond.get("historical_eligible_observations") or 0)
        clean_price_raw = p_bond.get("clean_price")
        clean_price_str = f"{float(clean_price_raw):.2f}%" if clean_price_raw is not None else "—"
        target_raw = p_bond.get("target_clean_price", 100.0)
        target_str = f"{float(target_raw):.0f}%"
        net_bps_raw = p_bond.get("expected_net_distance_bps")
        net_pct_str = (
            f"{float(net_bps_raw) / 100.0:+.2f}%"
            if is_up and net_bps_raw is not None
            else f"{-float(net_bps_raw) / 100.0:+.2f}%"
            if not is_up and net_bps_raw is not None
            else "—"
        )
        maturity_esc = html.escape(str(p_bond.get("maturity_date") or "—"))
        sessions_cnt = int(p_bond.get("sessions_to_maturity") or 0)
        risk_map = {"low": "низкий", "moderate": "средний", "high": "высокий"}
        risk_ru = risk_map.get(str(p_bond.get("risk_level") or "").strip().lower(), "—")
        note = (
            "Чистая цена ниже номинала перед погашением — статистически стремится к 100%."
            if is_up
            else "Чистая цена выше номинала перед погашением — давление к 100%: осторожно с переплатой; если бумага в портфеле, стоит рассмотреть фиксацию."
        )
        header_part = (
            f'<a href="{term_href}"><b>{title_esc}</b></a> (<code>{ticker_esc}</code>) · '
            f"<b>ОБЛИГАЦИЯ · {dir_badge}</b>"
            if alias_raw and alias_raw != ticker_raw
            else f'<a href="{term_href}"><b>{ticker_esc}</b></a> · <b>ОБЛИГАЦИЯ · {dir_badge}</b>'
        )
        return (
            f"{header_part}\n"
            f'<b>Терминал:</b> <a href="{wterm}">tbank.ru/terminal</a> · '
            f'<a href="{inv_href}">карточка облигации</a>\n\n'
            f"📊 <b>Винрейт:</b> {wr_pct} (n={obs_cnt}, нижняя оценка {wilson_pct})\n"
            f"<b>Чистая цена:</b> {clean_price_str} → <b>Номинал:</b> {target_str} "
            f"({net_pct_str} чистое схождение после 20 б.п. издержек)\n"
            f"<b>Погашение:</b> {maturity_esc} (~{sessions_cnt} торг. сессий)\n"
            f"<b>Риск-уровень:</b> {risk_ru}\n\n"
            f"{note}"
        )
    if signal.signal_type == "morning_retracement_recommendation":
        payload = signal.payload or {}
        direction = "ВВЕРХ" if payload.get("expected_direction") == "up" else "ВНИЗ"
        probability = _percent_ru(
            payload.get("target_probability", payload.get("model_probability"))
        )
        non_loss_probability = _percent_ru(payload.get("non_loss_probability"))
        historical = _percent_ru(payload.get("historical_target_probability"))
        historical_non_loss = _percent_ru(
            payload.get("historical_non_loss_probability")
        )
        lower = _percent_ru(payload.get("historical_target_probability_lower"))
        target_fraction = float(payload.get("target_fraction") or 0.50)
        target_label = f"R{round(target_fraction * 100)}"
        expected_at = _time_ru(payload.get("expected_hit_at"))
        expected_start = _time_ru(payload.get("expected_hit_window_start"))
        expected_end = _time_ru(payload.get("expected_hit_window_end"))
        deadline = _time_ru(payload.get("deadline_at"))
        wr_line = (
            f"📊 <b>Винрейт:</b> {historical}\n"
            if payload.get("historical_target_probability") is not None
            else ""
        )
        return (
            f'<a href="{term_href}"><b>{t_esc}</b></a> · '
            f"<b>ВОЗВРАТ {direction}</b>\n"
            f"{wr_line}"
            f"Вероятность цели {target_label}: <b>{probability}</b>\n"
            f"Вероятность результата без убытка: "
            f"<b>{non_loss_probability}</b>\n"
            f"Расчётный вход: {float(payload.get('entry_reference_price') or 0):g}\n"
            f"Цель {target_label}: "
            f"<b>{float(payload.get('target_price') or 0):g}</b>\n"
            f"Начальное ограничение убытка: "
            f"{float(payload.get('initial_stop_price') or 0):g}\n"
            f"Защита безубытка после: "
            f"{float(payload.get('break_even_trigger_price') or 0):g}\n"
            f"Ожидаемое время: около {expected_at} "
            f"(обычно {expected_start}–{expected_end})\n"
            f"Предельный срок: {deadline}\n"
            f"История правила: цель {historical}, "
            f"без убытка {historical_non_loss} "
            f"(осторожная оценка {lower}, "
            f"{int(payload.get('evidence_sample_count') or 0)} случаев)\n"
            f'<a href="{inv_href}">Открыть карточку инструмента</a>\n\n'
            "Исследовательская рекомендация: вероятность не гарантирует результат."
        )
    # Вложенность <b><a>…</a></b> у Bot API часто даёт 400; допустимо <a><b>…</b></a>.
    p_meta = signal.payload or {}
    llm_meta = p_meta.get("llm_analysis")
    if is_volatility_context_detector(signal.signal_type):
        verdict_ru = type_ru
    else:
        verdict_ru = ""
        if isinstance(llm_meta, dict) and llm_meta.get("trade_bias"):
            verdict_ru = format_llm_verdict_ru(
                str(llm_meta.get("trade_bias") or ""),
                str(llm_meta.get("suggested_action") or ""),
            )
    header_line = (
        f'<a href="{term_href}"><b>{t_esc}</b></a> · <b>{html.escape(verdict_ru)}</b>'
        if verdict_ru
        else f'<a href="{term_href}"><b>{t_esc}</b></a>'
    )
    header_block = (
        f"{header_line}\n"
        f'<b>Терминал:</b> <a href="{wterm}">tbank.ru/terminal</a> · '
        f'<a href="{inv_href}">карточка инструмента</a>'
    )
    blocks: list[str] = [header_block, detail or type_ru]
    sizing_html = str(p_meta.get("trade_sizing_html") or "").strip()
    if sizing_html:
        blocks.append(sizing_html)
    meta_lines: list[str] = []
    trader_badge = str(p_meta.get("trader_context_badge_ru") or "").strip()
    if trader_badge:
        meta_lines.append(f"<b>{html.escape(format_display_tickers_in_text(trader_badge))}</b>")
    news_anom = str(p_meta.get("news_anomaly_badge_ru") or "").strip()
    if news_anom:
        meta_lines.append(f"<b>{html.escape(format_display_tickers_in_text(news_anom))}</b>")
    crowd_badge = str(p_meta.get("crowd_divergence_badge_ru") or "").strip()
    if crowd_badge:
        meta_lines.append(f"<b>{html.escape(format_display_tickers_in_text(crowd_badge))}</b>")
    moex_pos_badge = str(p_meta.get("moex_positioning_badge_ru") or "").strip()
    if moex_pos_badge:
        meta_lines.append(f"<b>{html.escape(format_display_tickers_in_text(moex_pos_badge))}</b>")
    ext_venues_badge = str(p_meta.get("external_venues_badge_ru") or "").strip()
    if ext_venues_badge:
        meta_lines.append(_format_bold_label_line_html(format_display_tickers_in_text(ext_venues_badge)))
    global_pos_badge = str(p_meta.get("global_positioning_badge_ru") or "").strip()
    if global_pos_badge:
        meta_lines.append(_format_bold_label_line_html(format_display_tickers_in_text(global_pos_badge)))
    conf_note = str(p_meta.get("pattern_confidence_ru") or "").strip()
    quality_tier = str(quality.get("quality_tier") or "").strip().lower()
    if conf_note and quality_tier != "low":
        meta_lines.append(_format_bold_label_line_html(format_display_tickers_in_text(conf_note)))
    cluster_note = str(p_meta.get("cluster_annotation_ru") or "").strip()
    if cluster_note:
        meta_lines.append(_format_bold_label_line_html(format_display_tickers_in_text(cluster_note)))
    if meta_lines:
        blocks.append("\n".join(meta_lines))
    if hint and quality_tier == "low":
        blocks.append(hint)
    llm_html = str((signal.payload or {}).get("llm_analysis_html") or "").strip()
    if llm_html:
        blocks.append(llm_html)
    return "\n\n".join(blocks)


def format_plain_alert_ru(
    signal: TriggerSignal,
    *,
    ticker_terminal_url: str,
    instrument_page_url: str,
) -> str:
    """Простой текст без HTML (fallback для Telegram при ошибках разметки)."""
    payload = signal.payload or {}
    if signal.signal_type == "bond_maturity_convergence":
        alias_raw = str(signal.alias or "").strip()
        ticker_raw = str(signal.ticker or "").strip()
        title = f"{alias_raw} ({ticker_raw})" if alias_raw and alias_raw != ticker_raw else ticker_raw
        is_up = str(payload.get("price_direction") or "").strip().lower() == "up"
        dir_badge = "ЛОНГ К НОМИНАЛУ" if is_up else "ВЫШЕ НОМИНАЛА"
        wr_pct = _percent_ru(payload.get("historical_success_rate"))
        wilson_pct = _percent_ru(payload.get("historical_wilson_lower_bound"))
        obs_cnt = int(payload.get("historical_eligible_observations") or 0)
        clean_price_raw = payload.get("clean_price")
        clean_price_str = f"{float(clean_price_raw):.2f}%" if clean_price_raw is not None else "—"
        target_str = f"{float(payload.get('target_clean_price', 100.0)):.0f}%"
        net_bps_raw = payload.get("expected_net_distance_bps")
        net_pct_str = (
            f"{float(net_bps_raw) / 100.0:+.2f}%"
            if is_up and net_bps_raw is not None
            else f"{-float(net_bps_raw) / 100.0:+.2f}%"
            if not is_up and net_bps_raw is not None
            else "—"
        )
        maturity = str(payload.get("maturity_date") or "—")
        sessions_cnt = int(payload.get("sessions_to_maturity") or 0)
        risk_map = {"low": "низкий", "moderate": "средний", "high": "высокий"}
        risk_ru = risk_map.get(str(payload.get("risk_level") or "").strip().lower(), "—")
        return (
            f"{title} · ОБЛИГАЦИЯ · {dir_badge}\n"
            f"Терминал: {ticker_terminal_url} · карточка облигации: {instrument_page_url}\n\n"
            f"Винрейт: {wr_pct} (n={obs_cnt}, нижняя оценка {wilson_pct})\n"
            f"Чистая цена: {clean_price_str} -> Номинал: {target_str} "
            f"({net_pct_str} чистое схождение после 20 б.п. издержек)\n"
            f"Погашение: {maturity} (~{sessions_cnt} торг. сессий)\n"
            f"Риск-уровень: {risk_ru}"
        )
    interpretation = build_signal_interpretation(signal)
    detail = format_display_tickers_in_text(str(interpretation.get("headline_ru") or "").strip())
    hint = str(payload.get("quality_hint_ru") or "").strip()
    p_meta = signal.payload or {}
    llm_meta = p_meta.get("llm_analysis")
    if is_volatility_context_detector(signal.signal_type):
        verdict_ru = signal_type_ru(signal.signal_type)
    else:
        verdict_ru = ""
        if isinstance(llm_meta, dict) and llm_meta.get("trade_bias"):
            verdict_ru = format_llm_verdict_ru(
                str(llm_meta.get("trade_bias") or ""),
                str(llm_meta.get("suggested_action") or ""),
            )
    disp_ticker = format_display_ticker(signal.ticker)
    header_plain = f"{disp_ticker} · {verdict_ru}" if verdict_ru else disp_ticker
    blocks: list[str] = [
        f"{header_plain}\nТерминал: {ticker_terminal_url} · карточка инструмента: {instrument_page_url}",
        detail or signal_type_ru(signal.signal_type),
    ]
    meta_lines: list[str] = []
    trader_badge = str(p_meta.get("trader_context_badge_ru") or "").strip()
    if trader_badge:
        meta_lines.append(format_display_tickers_in_text(trader_badge))
    news_anom = str(p_meta.get("news_anomaly_badge_ru") or "").strip()
    if news_anom:
        meta_lines.append(format_display_tickers_in_text(news_anom))
    crowd_badge = str(p_meta.get("crowd_divergence_badge_ru") or "").strip()
    if crowd_badge:
        meta_lines.append(format_display_tickers_in_text(crowd_badge))
    moex_pos_badge = str(p_meta.get("moex_positioning_badge_ru") or "").strip()
    if moex_pos_badge:
        meta_lines.append(format_display_tickers_in_text(moex_pos_badge))
    ext_venues_badge = str(p_meta.get("external_venues_badge_ru") or "").strip()
    if ext_venues_badge:
        meta_lines.append(format_display_tickers_in_text(ext_venues_badge))
    global_pos_badge = str(p_meta.get("global_positioning_badge_ru") or "").strip()
    if global_pos_badge:
        meta_lines.append(format_display_tickers_in_text(global_pos_badge))
    conf_note = str(p_meta.get("pattern_confidence_ru") or "").strip()
    quality_tier = str(payload.get("quality_tier") or "").strip().lower()
    if conf_note and quality_tier != "low":
        meta_lines.append(format_display_tickers_in_text(conf_note))
    cluster_note = str(p_meta.get("cluster_annotation_ru") or "").strip()
    if cluster_note:
        meta_lines.append(format_display_tickers_in_text(cluster_note))
    if meta_lines:
        blocks.append("\n".join(meta_lines))
    if hint and quality_tier == "low":
        blocks.append(hint)
    llm_plain = str(payload.get("llm_analysis_plain") or "").strip()
    if llm_plain:
        blocks.append(llm_plain)
    return "\n\n".join(blocks)


def _format_bold_label_line_html(raw_line: str) -> str:
    """Bold the leading section label (keeping any emoji prefix unbolded) and escape HTML."""
    line = raw_line or ""
    if ":" not in line:
        return html.escape(line)
    head, rest = line.split(":", 1)
    idx = 0
    while idx < len(head) and not head[idx].isalnum() and head[idx] != "«":
        idx += 1
    prefix = head[:idx]
    label = head[idx:]
    if not label.strip():
        return html.escape(line)
    return f"{html.escape(prefix)}<b>{html.escape(label)}:</b>{html.escape(rest)}"


def _percent_ru(value: object) -> str:
    try:
        percent = float(value) * 100.0
    except (TypeError, ValueError):
        return "—"
    return f"{percent:.1f}%".replace(".", ",")


def _time_ru(value: object) -> str:
    if value in (None, ""):
        return "—"
    try:
        parsed = datetime.fromisoformat(str(value))
    except ValueError:
        return html.escape(str(value))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=_MOSCOW)
    return parsed.astimezone(_MOSCOW).strftime("%H:%M")
