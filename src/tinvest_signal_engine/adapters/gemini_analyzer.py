"""Google Gemini adapter implementing LlmAnalyzerPort."""

from __future__ import annotations

import contextlib
import json
import logging
import re
import time
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import Any

import httpx

from tinvest_signal_engine.adapters.llm_http import create_llm_http_client
from tinvest_signal_engine.application.signal_llm import LlmAnalyzerPort
from tinvest_signal_engine.domain.breaking_news_llm import (
    BreakingNewsDigestResult,
    BreakingNewsLlmContext,
)
from tinvest_signal_engine.domain.global_venues import (
    GLOBAL_CROSS_MARKET_TRUTH_RULE_RU,
)
from tinvest_signal_engine.domain.pattern_adaptation import (
    is_volatility_context_detector,
)
from tinvest_signal_engine.domain.signal_llm import (
    AssetPositionAnalysisResult,
    AssetPositionLlmContext,
    DerivativesAnomalyContext,
    DerivativesAnomalyResult,
    DividendGapContext,
    DividendGapDecision,
    LlmAnalysisResult,
    LlmSignalContext,
    LossAttributionContext,
    LossAttributionResult,
    PreMarketBriefingContext,
    PreMarketBriefingResult,
    RetracementGuardContext,
    RetracementGuardDecision,
    SwingLlmAnalysisResult,
    SwingLlmContext,
)
from tinvest_signal_engine.domain.text_utils import truncate_text_ellipsis

logger = logging.getLogger(__name__)


def _with_global_truth_rule(system_prompt: str) -> str:
    """Append global cross-market session-freshness and anti-hallucination rules."""
    return f"{system_prompt}\n\n{GLOBAL_CROSS_MARKET_TRUTH_RULE_RU}"

GEMINI_API_BASE = "https://generativelanguage.googleapis.com/v1beta"
DEFAULT_GATEKEEPER_MODEL = "gemini-3.8-flash"
DEFAULT_ANALYZER_MODEL = "gemini-pro-latest"
_PRO_FALLBACK_MODELS: tuple[str, ...] = (
    "gemini-3.1-pro-preview",
    "gemini-3.8-flash",
    "gemini-flash-latest",
    "gemini-3-flash-preview",
)
_FLASH_FALLBACK_MODELS: tuple[str, ...] = (
    "gemini-3.8-flash",
    "gemini-flash-latest",
    "gemini-3-flash-preview",
    "gemini-flash-lite-latest",
)


def _parse_gemini_json_object(raw_text: str) -> dict[str, Any]:
    """Parse Gemini JSON response, stripping optional fences and unwrapping single-item lists."""
    cleaned = (raw_text or "").strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned, flags=re.IGNORECASE)
        cleaned = re.sub(r"\s*```$", "", cleaned)
        cleaned = cleaned.strip()
    parsed = json.loads(cleaned)
    if isinstance(parsed, list) and parsed and isinstance(parsed[0], dict):
        return parsed[0]
    if isinstance(parsed, dict):
        return parsed
    raise ValueError(f"Expected JSON object from Gemini, got {type(parsed).__name__}")


def _extract_candidate_text(data: dict[str, Any]) -> str:
    """Extract non-thought text from Gemini response candidates, stripping JSON fences."""
    candidates = data.get("candidates") or []
    if not candidates:
        return ""
    parts = candidates[0].get("content", {}).get("parts") or []
    non_thought = "".join(
        str(p.get("text") or "")
        for p in parts
        if isinstance(p, dict) and not p.get("thought")
    ).strip()
    raw = non_thought
    if not raw:
        raw = "".join(
            str(p.get("text") or "")
            for p in parts
            if isinstance(p, dict)
        ).strip()
    if raw.startswith("```"):
        raw = re.sub(r"^```(?:json)?\s*|\s*```$", "", raw, flags=re.IGNORECASE).strip()
    return raw


def _fmt_pct_1(val: float) -> str:
    return "0.0%" if abs(val) < 0.05 else f"{val:+.1f}%"


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def _fmt_num_2(val: float) -> str:
    return "0.00" if abs(val) < 0.005 else f"{val:+.2f}"


class GeminiLlmAnalyzer(LlmAnalyzerPort):
    """Communicates with Google Gemini models using httpx without external SDKs."""

    def __init__(
        self,
        *,
        api_key: str,
        gatekeeper_model: str = DEFAULT_GATEKEEPER_MODEL,
        analyzer_model: str = DEFAULT_ANALYZER_MODEL,
        timeout_seconds: float = 35.0,
        client: httpx.Client | None = None,
        lightweight_signal_types: frozenset[str] = frozenset(),
    ) -> None:
        self._api_key = api_key.strip()
        self._gatekeeper_model = gatekeeper_model
        self._analyzer_model = analyzer_model
        self._timeout = timeout_seconds
        self._client = client or create_llm_http_client(timeout_seconds=timeout_seconds)
        self._retry_after = 0.0
        self._lightweight_signal_types = frozenset(
            s.strip().lower() for s in lightweight_signal_types if s.strip()
        )

    @property
    def enabled(self) -> bool:
        return bool(self._api_key)

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._client.close()

    def is_news_relevant(
        self, ticker: str, signal_type: str, news_title: str
    ) -> bool:
        """Fast binary check using lightweight Flash-Lite model."""
        if not self.enabled or not news_title.strip():
            return False

        prompt = (
            f'Тикер: {ticker}. Движение: {signal_type}. Новость: "{news_title.strip()}".\n'
            "Является ли эта новость прямым фундаментальным или корпоративным катализатором "
            "движения котировок (отчетность, дивиденды, санкции, сделки M&A, аварии, регулирование)?\n"
            "Ответь строго одним словом: ДА или НЕТ."
        )

        url = f"{GEMINI_API_BASE}/models/{self._gatekeeper_model}:generateContent"
        gen_cfg: dict[str, Any] = {
            "maxOutputTokens": 32,
            "temperature": 0.0,
        }
        if "lite" not in self._gatekeeper_model.lower() and "pro" not in self._gatekeeper_model.lower():
            gen_cfg["thinkingConfig"] = {"thinkingBudget": 0}
        payload = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": gen_cfg,
        }

        try:
            resp = self._post_with_fallback(url, payload)
            if resp is None or resp.status_code != 200:
                logger.warning(
                    "Gemini gatekeeper returned HTTP %s",
                    resp.status_code if resp else "None",
                )
                return False

            data = resp.json()
            text = _extract_candidate_text(data).upper()
            if not text:
                return False
            clean_ans = re.sub(r"^[^А-ЯЁA-Z]+", "", text)
            return clean_ans.startswith(("ДА", "YES"))
        except Exception as ex:
            logger.warning("Gemini gatekeeper error for %s: %s", ticker, ex)
            return False

    def is_breaking_news_publishable(
        self,
        *,
        title: str,
        summary: str = "",
        category: str = "",
        tickers: tuple[str, ...] = (),
        linked_move_note: str = "",
        flow_note: str = "",
        position_warning: str = "",
        watchlist_hit: str = "",
        source_url: str = "",
        today_msk_str: str = "",
        recent_published_headlines: tuple[str, ...] = (),
    ) -> bool | None:
        """Fast binary YES/NO gatekeeper using Flash-Lite (free-tier / 1-2 output tokens).

        Returns True (publish), False (veto/keep in ticker history only), or None (API error).
        """
        if not self.enabled or not title.strip():
            return None

        today_str = today_msk_str or datetime.now(tz=ZoneInfo("Europe/Moscow")).strftime("%d.%m.%Y")
        ctx_parts: list[str] = [f"Сегодня: {today_str} МСК"]
        if category:
            ctx_parts.append(f"Категория: {category}")
        if tickers:
            ctx_parts.append("Тикеры: " + ", ".join(tickers[:6]))
        if linked_move_note:
            ctx_parts.append(f"Импульс 5м: {linked_move_note}")
        if flow_note:
            ctx_parts.append(f"Поток: {flow_note}")
        if position_warning:
            ctx_parts.append(position_warning)
        elif watchlist_hit:
            ctx_parts.append(f"В вотчлисте: {watchlist_hit}")
        if source_url:
            ctx_parts.append(f"URL: {source_url[:100]}")
        ctx_line = " | ".join(ctx_parts)
        clean_summary = " ".join((summary or "").split())[:260]

        recent_block = ""
        if recent_published_headlines:
            lines = "\n".join(f"- {h[:130]}" for h in recent_published_headlines[-15:] if h.strip())
            if lines:
                recent_block = (
                    "Уже опубликовано в канале за последние 6 часов (НЕ повторять те же события!):\n"
                    f"{lines}\n"
                )

        prompt = (
            "Ты строгий бинарный фильтр срочных рыночных новостей для трейдера MOEX (акции, фьючерсы, валюта, сырьё, крипто).\n"
            "Ответь строго ОДНИМ словом: ДА или НЕТ.\n"
            "Отвечай ДА только если это НОВЫЙ, происходящий СЕЙЧАС (сегодня/вчера) рыночный факт/решение/шок, способный сдвинуть цену или ожидания: "
            "решение по ставке, дивиденды (рекомендация/отмена/сюрприз), SPO/IPO/допэмиссия/байбэк/делистинг, санкции, M&A, "
            "авария/остановка производства, дефолт/техдефолт, сильный сюрприз в отчётности/гайденсе, либо подтверждённый ценовой импульс.\n"
            "Отвечай НЕТ если это: ДУБЛИКАТ или пересказ события, уже опубликованного выше (даже другими словами, на другом языке или от другого источника), "
            "ретроспектива, итоги прошлых месяцев или года, пересказ старых событий (произошедших недели/месяцы назад), "
            "радио/ТВ-передача, подкаст, плановая выплата купонов/погашение облигаций, ежедневный курс ЦБ, "
            "мнения/прогнозы аналитиков, обзоры/дайджесты, общие заявления/обсуждения без решения, мелкий PR или нерыночная новость.\n"
            f"{recent_block}"
            f"Контекст: {ctx_line}\n"
            f"Заголовок: {title.strip()}\n"
            + (f"Кратко: {clean_summary}\n" if clean_summary and clean_summary != title.strip() else "")
            + "Ответ:"
        )

        url = f"{GEMINI_API_BASE}/models/{self._gatekeeper_model}:generateContent"
        gen_cfg: dict[str, Any] = {
            "maxOutputTokens": 256,
            "temperature": 0.0,
        }
        if "lite" not in self._gatekeeper_model.lower() and "pro" not in self._gatekeeper_model.lower():
            gen_cfg["thinkingConfig"] = {"thinkingBudget": 0}
        payload = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": gen_cfg,
        }

        try:
            resp = self._post_with_fallback(url, payload)
            if resp is None or resp.status_code != 200:
                logger.warning(
                    "Gemini breaking-news gate returned HTTP %s",
                    resp.status_code if resp else "None",
                )
                return None

            data = resp.json()
            text = _extract_candidate_text(data).upper()
            if not text:
                return None
            clean_ans = re.sub(r"^[^А-ЯЁA-Z]+", "", text)
            if clean_ans.startswith(("ДА", "YES")):
                return True
            if clean_ans.startswith(("НЕТ", "NO")) or clean_ans == "Н":
                return False
            logger.warning("Gemini breaking-news gate unexpected answer: %r", text)
            return None
        except Exception as ex:
            logger.warning("Gemini breaking-news gate error: %s", ex)
            return None

    def analyze_signal(
        self, context: LlmSignalContext
    ) -> LlmAnalysisResult | None:
        """Structured analysis of signal and filtered news using Flash model."""
        if not self.enabled:
            return None

        news_text = (
            "\n".join(
                f"- [{n.source or 'Новость'}] {n.title}" + (f": {n.summary}" if n.summary else "")
                for n in context.news_items
            )
            if context.news_items
            else "Специфичных корпоративных новостей в ленте за последние часы не зафиксировано (технический импульс / крупная заявка)."
        )

        facts_lines = [
            f"Тикер: {context.ticker}",
        ]
        if context.instrument_name:
            facts_lines.append(f"Инструмент: {context.instrument_name} ({context.asset_class or 'актив'})")
        facts_lines.append(f"Тип сигнала: {context.signal_type}")
        if context.headline_ru:
            facts_lines.append(f"Данные сигнала: {context.headline_ru}")
        if context.trade_direction:
            facts_lines.append(f"Направление: {context.trade_direction}")
        if context.price_change_pct is not None:
            facts_lines.append(f"Изменение цены: {_fmt_pct_2(context.price_change_pct)}")
        if context.last_price is not None:
            facts_lines.append(f"Текущая/последняя цена: {context.last_price}")
        if context.lots is not None:
            facts_lines.append(f"Объем сделок: {context.lots:.0f} лотов")
        if context.notional_rub is not None:
            if context.notional_rub >= 1_000_000:
                facts_lines.append(f"Оборот: {context.notional_rub / 1_000_000:.2f} млн ₽")
            else:
                facts_lines.append(f"Оборот: {context.notional_rub:,.0f} ₽")
        if context.volume_ratio is not None:
            facts_lines.append(f"Кратность объема к норме: {context.volume_ratio:.1f}x")
        if context.signed_delta_lots is not None:
            sign = "+" if context.signed_delta_lots > 0 else ""
            delta_comment = (
                "преобладание рыночных покупок"
                if context.signed_delta_lots > 0
                else "преобладание рыночных продаж"
                if context.signed_delta_lots < 0
                else "нейтральный баланс сделок"
            )
            facts_lines.append(
                f"Дельта сделок (кумулятивная): {sign}{context.signed_delta_lots:,.0f} лотов ({delta_comment})"
            )
        if context.delta_ratio_pct is not None:
            facts_lines.append(f"Доля направленного объема (Delta/Volume): {_fmt_pct_1(context.delta_ratio_pct)}")
        if context.orderbook_imbalance is not None:
            facts_lines.append(f"Дисбаланс стакана (OBI): {_fmt_num_2(context.orderbook_imbalance)}")
        if context.spread_bps is not None:
            facts_lines.append(f"Спред в стакане: {context.spread_bps:.1f} б.п.")
        if context.open_interest_delta is not None:
            facts_lines.append(f"Изменение открытого интереса (ΔOI): {context.open_interest_delta:+,.0f} контрактов")
        if context.positioning_context:
            facts_lines.append(f"Позиционирование участников (физлица vs юрлица MOEX): {context.positioning_context}")
        if context.crowd_context:
            facts_lines.append(f"Сентимент толпы и межрыночный контекст: {context.crowd_context}")
        if context.market_regime:
            facts_lines.append(f"Рыночный режим: {context.market_regime}")
        if context.underlying_benchmark:
            facts_lines.append(f"Базовый актив и специфика: {context.underlying_benchmark}")
        if context.recent_signals_history:
            facts_lines.append("Хронология недавних сигналов инструмента (за последний час):")
            facts_lines.extend(f"  • {sig_item}" for sig_item in context.recent_signals_history)
        if context.session_price_context:
            facts_lines.append(f"Контекст сессии / тренда: {context.session_price_context}")

        system_prompt = (
            "Ты — профессиональный трейдер и количественный аналитик микроструктуры Мосбиржи (акции и срочный рынок).\n"
            "Твоя задача — объективно проанализировать торговый импульс, микроструктуру ордеров (объемы, дельту сделок, стакан), "
            "поведение базового актива и новостной фон, чтобы дать трейдеру точное, профессиональное объяснение ситуации и конкретный торговый план.\n\n"
            "КРИТИЧЕСКИ ВАЖНЫЕ ПРАВИЛА И ОГРАНИЧЕНИЯ:\n"
            "1. ПРИОРИТЕТ МИКРОСТРУКТУРЫ И ЦЕНЫ НАД НОВОСТЯМИ:\n"
            "   - Если цена инструмента падает и/или кумулятивная дельта сделок отрицательная (рыночные продажи), КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО "
            "     выдавать бычий вердикт (LONG / BUY_MOMENTUM), даже если в новостной ленте есть внешне позитивные заголовки!\n"
            "   - Если новости кажутся позитивными, но инструмент падает с отрицательной дельтой — это распродажа на фактах (sell the news), "
            "     фиксация прибыли, либо раскорреляция с внешними рынками. Отражай реальное движение цены и факты стакана.\n"
            "2. СИММЕТРИЯ ЧИСТО ОБЪЕМНЫХ СИГНАЛОВ (volume_spike, trade_rate_spike):\n"
            "   - Объем сам по себе симметричен (на каждую покупку приходится продажа). Если изменение цены минимально, а знак дельты нейтрален "
            "     или неизвестен — ЗАПРЕЩЕНО выдумывать 'преобладание покупателей' или 'преобладание продавцов'. В таком случае trade_bias "
            "     ОБЯЗАН быть NEUTRAL или RANGE, а suggested_action — WAIT_CONFIRMATION или AVOID.\n"
            "3. СПЕЦИФИКА БАЗОВЫХ АКТИВОВ И БЕНЧМАРКОВ:\n"
            "   - Фьючерс NG на Мосбирже отслеживает американский Henry Hub (США, NYMEX), а НЕ европейский газ (TTF) и НЕ тарифы Газпрома. "
            "     Рост цен в Европе из-за холодов часто не касается США из-за избытка добычи и емкости СПГ-заводов. Не путай европейские новости с американским бенчмарком!\n"
            "   - Российские фьючерсы на металлы и сырьё (GD, SV, PT, PD, CE, BR, NG) ведомы зарубежными биржами по часовому поясу: "
            "     ночь до 10:00 МСК — Азия (Китай SHFE, Япония TOCOM/OSE, 24/7 OKX XAU/XAG); 10:00–15:30 МСК — Европа (ICE/LME, SHFE); "
            "     15:30–00:00 МСК — США (COMEX/NYMEX/CME, CFTC). Открытый интерес на MOEX по мировому сырью вторичен — приоритет отдавай данным зарубежных площадок (OI/ΔOI/поток SHFE/TOCOM/ICE/COMEX/OKX/CFTC).\n"
            "4. УЧЕТ ХРОНОЛОГИИ И СТРУКТУРНЫХ 5M-ПАТТЕРНОВ (ДЕРЖИ КОНТЕКСТ):\n"
            "   - Оценивай сигнал в контексте недавних алертов по этому инструменту. Если недавний алерт показал всплеск объема с отрицательной дельтой, "
            "     а текущий алерт — импульс вниз, это единая развивающаяся волна распродаж (Breakout Follow).\n"
            "   - Для разворотных ловушек и снятий ликвидности (bull_trap_short, bear_trap_long, ib_sweep_long/short, "
            "     absorption_pinbar_long/short, pdl_sweep_long, pdh_sweep_short, us_judas_long/short, trapped_aggressor_long/short) "
            "     оценивай снятие стопов / запертый объём / лимитное поглощение (LIQUIDITY_SWEEP или SELL_OFF_ABSORPTION). "
            "     Для краткосрочных 5m-сетапов используй ТОЛЬКО консервативный, ближайший ориентир Take Profit (с учётом уже прошедшего импульса свечи) "
            "     и ставь invalidation_level С ЗАПАСОМ ЗА экстремум выноса/тени (из поля invalidation_price), НИКОГДА вплотную на край шпильки, где выбивает обычным ретестом.\n"
            "   - Для трендовых паттернов продолжения, ретеста FVG и межрыночного догона (impulse_shelf_long/short, "
            "     oi_squeeze_breakout_long/short с ΔOI > 0, fvg_retest_long/short, cross_metal_lead_lag_long/short) "
            "     оценивай импульс как VOLATILITY_BREAKOUT / MOMENTUM_FLOW (BREAKOUT_FOLLOW или BUY_MOMENTUM) с чёткой отменой по расчётному стопу.\n"
            "5. МЕХАНИКА КРУПНЫХ УЧАСТНИКОВ И ПСИХОЛОГИЯ ТОЛПЫ (КОГДА НЕТ ВНЕШНИХ НОВОСТЕЙ):\n"
            "   - Если движение не вызвано внешним новостным импульсом, всегда анализируй взаимодействие участников разного масштаба: "
            "     крупному капиталу нужна встречная ликвидность, чтобы набрать или разгрузить объём по выгодной цене. "
            "     Из-за повторяемой психологии толпы (стоп-лоссы за очевидными максимумами/минимумами и границами сессий, "
            "     запоздалые входы на FOMO при пробое, эмоциональные рыночные ордера, перекос в позиционировании розницы) "
            "     цену регулярно ведут к таким зонам ликвидности или поглощают поток за счёт спешащих участников.\n"
            "   - Объясняй эту механику ТОЛЬКО тогда, когда она реально подтверждается фактами текущего сигнала:\n"
            "     • Ложные выносы и снятие уровней (bull_trap, bear_trap, pdh/pdl_sweep, ib_sweep, us_judas, absorption_pinbar, "
            "       длинная тень с возвратом): опиши сбор стоп-ликвидности или вовлечение запоздалых пробойщиков за очевидным уровнем "
            "       для набора встречной позиции по более выгодной цене.\n"
            "     • Запертый объём и сквиз (trapped_aggressor, движение на сокращении ОИ, импульс против перегретого позиционирования физлиц "
            "       или сентимента толпы): объясни, чьи вынужденные закрытия (стопы или маржин-коллы застрявшей стороны) дают топливо движению "
            "       либо как лимитный участник поглотил эмоциональный рыночный поток.\n"
            "     • Инициативный выход из сжатия/полки (oi_squeeze_breakout с ΔOI > 0, impulse_shelf, confirmed_impulse, направленный volume_spike/price_jump): "
            "       оцени, идёт ли выход накопленного объёма с вынужденным догоном опоздавших участников, либо есть риск разгрузки в FOMO-покупки/продажи у края диапазона.\n"
            "   - СТРОГИЙ ЗАПРЕТ НА НАТЯЖКИ И КОНСПИРОЛОГИЮ: если сигнал чисто симметричный/нейтральный (цена почти на месте, нейтральная дельта, "
            "     нет снятия уровня или запертой стороны) — НЕ придумывай «охоту за стопами», а честно фиксируй нейтральный баланс потока заявок. "
            "     Пиши спокойно и профессионально; КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНЫ жаргонизмы вроде «кукл», «кукловод», «манипуляторы», «хомяки».\n"
            "6. ФОРМАТ ОТВЕТА: строго валидный JSON без Markdown-разметки."
        )
        if is_volatility_context_detector(context.signal_type):
            system_prompt += (
                "\n7. ДЕТЕКТОР ВОЛАТИЛЬНОСТИ/АКТИВНОСТИ (НЕ НАПРАВЛЕННЫЙ СИГНАЛ):\n"
                "   - Это базовый детектор всплеска активности/волатильности, а не торговый сигнал входа.\n"
                "   - Поле trade_bias ОБЯЗАНО быть \"NEUTRAL\", suggested_action — \"WAIT_CONFIRMATION\".\n"
                "   - Описывай факты объективно: масштаб оборота, баланс потока/дельты, новости и риски."
            )

        user_prompt = f"""ФАКТЫ И МИКРОСТРУКТУРА СИГНАЛА:
{chr(10).join(facts_lines)}

НОВОСТНОЙ И РЫНОЧНЫЙ ФОН:
{news_text}

Сформируй JSON со следующими полями:
- "orderflow_interpretation": string (краткий анализ потока ордеров: преобладание покупок, продаж или нейтральный баланс на основе дельты, стакана и динамики цены, в 1 предложение)
- "market_context_summary": string (краткий содержательный анализ конъюнктуры: масштаб оборота в рублях/лотах, динамика спроса/предложения в стакане, связь с предыдущими сигналами, в 1-2 предложениях на русском)
- "catalyst_summary": string (конкретные причины движения: если в блоке НОВОСТНОЙ И РЫНОЧНЫЙ ФОН есть подтверждённые новости, макро-статистика или сдвиг базового спота — чётко свяжи их с импульсом; если внешних новостей нет — начни с «Внешних новостей нет — ...» или «Без новостного повода: ...» и в 1–2 точных предложениях объясни механику участников/ликвидности/психологии толпы, если она подтверждается цифрами и уровнями, либо честный баланс потока заявок при нейтральном сигнале)
- "has_catalyst": boolean (true если есть прямой внешний новостной инфоповод, иначе false)
- "reaction_type": string (одно из: FUNDAMENTAL_PRICING, SPECULATIVE_PUMP, LIQUIDITY_SWEEP, VOLATILITY_BREAKOUT, MOMENTUM_FLOW, SELL_OFF_ABSORPTION, NOISE)
- "trade_bias": string ("LONG", "SHORT", "RANGE" или "NEUTRAL")
- "suggested_action": string (одно из: BUY_MOMENTUM, BREAKOUT_FOLLOW, WAIT_CONFIRMATION, WAIT_PULLBACK, FADE, AVOID)
- "risk_factor": string (конкретный рыночный риск для этого сценария в 1 предложение на русском)
- "invalidation_level": string (условие отмены сценария, конкретный уровень цены или поведение стакана)
- "confidence_score": float (от 0.0 до 1.0)
"""

        use_lightweight = context.signal_type.strip().lower() in self._lightweight_signal_types
        target_model = self._gatekeeper_model if use_lightweight else self._analyzer_model
        max_tokens = 1024 if use_lightweight else 1400
        url = f"{GEMINI_API_BASE}/models/{target_model}:generateContent"
        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": _with_global_truth_rule(system_prompt)}]},
            "contents": [{"parts": [{"text": user_prompt}]}],
            "generationConfig": {
                "responseMimeType": "application/json",
                "maxOutputTokens": max_tokens,
                "temperature": 0.1,
                "thinkingConfig": {"thinkingBudget": 0},
            },
        }

        try:
            resp = self._post_with_fallback(url, payload)
            if resp is None or resp.status_code != 200:
                logger.warning(
                    "Gemini analyzer returned HTTP %s",
                    resp.status_code if resp else "None",
                )
                return None

            data = resp.json()
            raw_text = _extract_candidate_text(data)
            if not raw_text:
                return None
            try:
                parsed = _parse_gemini_json_object(raw_text)
            except (json.JSONDecodeError, ValueError) as parse_err:
                retry_tokens = max(max_tokens + 400, 1400)
                logger.warning(
                    "Gemini JSON parse failed for %s (%s); retrying once with maxOutputTokens=%d",
                    context.ticker,
                    parse_err,
                    retry_tokens,
                )
                retry_payload = {
                    **payload,
                    "generationConfig": {
                        **payload["generationConfig"],
                        "maxOutputTokens": retry_tokens,
                    },
                }
                resp = self._post_with_fallback(url, retry_payload)
                if resp is None or resp.status_code != 200:
                    return None
                data = resp.json()
                raw_text = _extract_candidate_text(data)
                if not raw_text:
                    return None
                parsed = _parse_gemini_json_object(raw_text)

            usage = data.get("usageMetadata", {})
            tokens_used = int(usage.get("totalTokenCount") or 0)
            model_used = str(resp.extensions.get("gemini_model") or target_model)

            return LlmAnalysisResult(
                has_catalyst=bool(parsed.get("has_catalyst")),
                catalyst_summary=str(parsed.get("catalyst_summary") or "").strip(),
                reaction_type=str(parsed.get("reaction_type") or "UNKNOWN").strip(),
                trade_bias=str(parsed.get("trade_bias") or "NEUTRAL").strip(),
                suggested_action=str(parsed.get("suggested_action") or "AVOID").strip(),
                risk_factor=str(parsed.get("risk_factor") or "").strip(),
                invalidation_level=str(parsed.get("invalidation_level") or "").strip(),
                market_context_summary=str(parsed.get("market_context_summary") or "").strip(),
                confidence_score=float(parsed.get("confidence_score") or 0.5),
                model_used=model_used,
                tokens_used=tokens_used,
                orderflow_interpretation=str(parsed.get("orderflow_interpretation") or "").strip(),
            )
        except Exception as ex:
            logger.warning("Gemini analyzer error for %s: %s", context.ticker, ex)
            return None

    def analyze_swing_signal(
        self, context: SwingLlmContext
    ) -> SwingLlmAnalysisResult | None:
        """Generate plain-Russian, jargon-free explanation, reasons, and risk for a SWING card."""
        if not self.enabled:
            return None

        news_text = (
            "\n".join(
                f"- [{n.source or 'Новость'}] {n.title}" + (f": {n.summary}" if n.summary else "")
                for n in context.news_items
            )
            if context.news_items
            else "Свежих профильных новостей за последние 48 часов не найдено."
        )
        dir_ru = "ЛОНГ (ставка на рост)" if context.direction.strip().lower() == "long" else "ШОРТ (ставка на снижение)"
        facts_lines = [
            f"Инструмент: {context.ticker}" + (f" — {context.instrument_name}" if context.instrument_name else ""),
            f"Направление идеи: {dir_ru}",
        ]
        if context.holding_window_ru:
            facts_lines.append(f"Горизонт удержания: {context.holding_window_ru}")
        if context.entry_mid > 0:
            facts_lines.append(
                f"Зона входа: {context.entry_low:g}–{context.entry_high:g} (ориентир {context.entry_mid:g}), "
                f"цели {context.tp1_price:g} / {context.tp2_price:g}, стоп {context.stop_price:g}, "
                f"потенциал/риск {context.risk_reward:.1f}:1"
            )
        if context.human_setup_hint_ru:
            facts_lines.append(f"Черновое описание сетапа: {context.human_setup_hint_ru}")
        if context.raw_pattern_notes_ru:
            facts_lines.append(f"Технические заметки алгоритма (переведи на простой язык!): {context.raw_pattern_notes_ru}")
        if context.positioning_summary_ru:
            facts_lines.append(f"Позиционирование участников: {context.positioning_summary_ru}")
        if context.underlying_benchmark:
            facts_lines.append(f"Специфика базового актива: {context.underlying_benchmark}")

        system_prompt = (
            "Ты — старший рыночный редактор и СТРОГИЙ СОБЫТИЙНЫЙ ФИЛЬТР для среднесрочных (свинг) сигналов.\n"
            "Объясни среднесрочную торговую идею ПРОСТЫМ, ЖИВЫМ, ПОНЯТНЫМ РУССКИМ ЯЗЫКОМ и проверь, "
            "подтверждается ли она реальной мировой обстановкой, макроданными, новостями или предстоящими значимыми событиями.\n"
            "КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО:\n"
            "- упоминать названия академических индикаторов, авторов, формулы и внутренние аббревиатуры "
            "(NVI, PVI, Fosback, SMA, EMA, ATR, CLV, OBV, VPT, MFI, CMF, VCP, NR7, NR4, IB, SFP, FVG, BOS, "
            "TIC, POC, OLS, Amihud, SampEn, Kendall, Spearman, Parkinson, Garman-Klass, Yang-Zhang, Z60, R:R, «без EMA», FUTOI);\n"
            "- выдумывать несуществующие новости, события или даты;\n"
            "- противоречить заданному направлению идеи (ЛОНГ/ШОРТ) в тексте объяснения.\n"
            "КРИТИЧЕСКОЕ ПРАВИЛО СОБЫТИЙНОГО ФИЛЬТРА:\n"
            "- Поставь event_catalyst_supported=true и event_alignment='supports' ТОЛЬКО если есть конкретное "
            "текущее мировое/макро/геополитическое/сырьевое/корпоративное событие ИЛИ значимое предстоящее событие, "
            "которое логично объясняет или поддерживает движение цены в заданном направлении на горизонте удержания.\n"
            "- При объяснении реакции рынка держи в уме механику участников разного масштаба и психологию толпы: "
            "крупным участникам нужна встречная ликвидность (сбор стопов, набор на панике или разгрузка об оптимизм), "
            "описывай это спокойно, без жаргонизмов («кукловод», «манипуляторы», «хомяки»), только когда соответствует фактам.\n"
            "- Если реальных текущих или предстоящих событий, объясняющих движение, НЕТ (чисто технический сигнал в вакууме) — "
            "ставь event_catalyst_supported=false, event_alignment='none' и коротко укажи причину в reject_reason_ru.\n"
            "- Если текущие или предстоящие события ПРОТИВОРЕЧАТ направлению идеи — ставь event_catalyst_supported=false, "
            "event_alignment='contradicts' и коротко объясни противоречие в reject_reason_ru.\n"
            "Ответ — строго валидный JSON без Markdown-обёртки."
        )
        macro_lines: list[str] = []
        if context.market_regime_summary_ru:
            macro_lines.append(f"- Режим рынка: {context.market_regime_summary_ru}")
        if context.global_quotes_summary_ru:
            macro_lines.append(f"- Глобальные ориентиры: {context.global_quotes_summary_ru}")
        macro_text = "\n".join(macro_lines) if macro_lines else "Нет данных о текущем макро-режиме."
        calendar_text = (
            "\n".join(f"- {ev}" for ev in context.upcoming_calendar_events_ru)
            if context.upcoming_calendar_events_ru
            else "Значимых событий в локальном календаре не указано."
        )
        web_macro_text = (
            context.web_macro_context_ru.strip()
            if context.web_macro_context_ru and context.web_macro_context_ru.strip()
            else "Дополнительная интернет-сводка отсутствует."
        )
        user_prompt = f"""ДАННЫЕ СВИНГ-ИДЕИ:
{chr(10).join(facts_lines)}

МАКРО-РЕЖИМ И ГЛОБАЛЬНЫЕ РЫНКИ:
{macro_text}

ПРЕДСТОЯЩИЕ ЗНАЧИМЫЕ СОБЫТИЯ (КАЛЕНДАРЬ):
{calendar_text}

АКТУАЛЬНАЯ ОБСТАНОВКА И НОВОСТИ ИЗ ИНТЕРНЕТА:
{web_macro_text}

ПОСЛЕДНИЕ НОВОСТИ ИЗ ЛЕНТ:
{news_text}

Верни JSON со следующими полями:
- "idea_summary_ru": string (1–2 понятных предложения на русском: что сейчас происходит на дневном графике и почему возникла идея, без аббревиатур и формул)
- "reasons_summary_ru": string (1–2 коротких предложения: какая именно текущая ситуация в мире/макро/новостях объясняет движение)
- "upcoming_events_impact_ru": string (1 короткое предложение о влиянии значимых предстоящих событий на горизонте идеи; пустая строка "", если значимых предстоящих событий нет)
- "has_catalyst": boolean (true только если есть реальный внешний новостной драйвер в последних новостях/интернете)
- "event_catalyst_supported": boolean (true только если текущая обстановка ИЛИ значимые предстоящие события логично объясняют и поддерживают направление идеи)
- "event_alignment": string (строго одно из: "supports" | "none" | "contradicts")
- "reject_reason_ru": string (краткая причина на русском, если event_catalyst_supported=false; иначе пустая строка "")
- "risk_summary_ru": string (1 короткое конкретное предложение о главном риске сценария для этой идеи, без общих фраз)"""

        url = f"{GEMINI_API_BASE}/models/{self._analyzer_model}:generateContent"
        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": _with_global_truth_rule(system_prompt)}]},
            "contents": [{"parts": [{"text": user_prompt}]}],
            "generationConfig": {
                "responseMimeType": "application/json",
                "maxOutputTokens": 800,
                "temperature": 0.2,
                "thinkingConfig": {"thinkingBudget": 0},
            },
        }
        try:
            resp = self._post_with_fallback(url, payload)
            if resp is None or resp.status_code != 200:
                logger.warning(
                    "Gemini swing analyzer returned HTTP %s",
                    resp.status_code if resp else "None",
                )
                return None
            data = resp.json()
            raw_text = _extract_candidate_text(data)
            if not raw_text:
                return None
            parsed = json.loads(raw_text)
            usage = data.get("usageMetadata", {})
            tokens_used = int(usage.get("totalTokenCount") or 0)
            model_used = str(resp.extensions.get("gemini_model") or self._analyzer_model)
            idea_txt = str(parsed.get("idea_summary_ru") or "").strip()
            if not idea_txt:
                return None
            raw_align = str(parsed.get("event_alignment") or "").strip().lower()
            has_cat = bool(parsed.get("has_catalyst"))
            if raw_align not in {"supports", "none", "contradicts"}:
                raw_align = "supports" if has_cat else "none"
            raw_supported = parsed.get("event_catalyst_supported")
            supported = (
                bool(raw_supported)
                if raw_supported is not None
                else (has_cat and raw_align != "contradicts")
            )
            if raw_align == "contradicts":
                supported = False
            return SwingLlmAnalysisResult(
                idea_summary_ru=idea_txt,
                reasons_summary_ru=str(parsed.get("reasons_summary_ru") or "").strip(),
                risk_summary_ru=str(parsed.get("risk_summary_ru") or "").strip(),
                has_catalyst=has_cat,
                model_used=model_used,
                tokens_used=tokens_used,
                event_catalyst_supported=supported,
                event_alignment=raw_align,
                upcoming_events_impact_ru=str(parsed.get("upcoming_events_impact_ru") or "").strip(),
                reject_reason_ru=str(parsed.get("reject_reason_ru") or "").strip(),
            )
        except Exception as ex:
            logger.warning("Gemini swing analyzer error for %s: %s", context.ticker, ex)
            return None

    def analyze_position_report(
        self, context: AssetPositionLlmContext
    ) -> AssetPositionAnalysisResult | None:
        """Analyze long/short position breakdown, macro drivers and sentiment."""
        if not self.enabled:
            return None

        news_text = (
            "\n".join(
                f"- [{n.source or 'Новость'}] {n.title}" + (f": {n.summary}" if n.summary else "")
                for n in context.recent_news
            )
            if context.recent_news
            else "Специфичных срочных новостей за последние часы не зафиксировано."
        )

        system_prompt = (
            "Ты — старший макро-аналитик сырьевых и валютных рынков (эксперт по отчетам CoT / SHFE / Мосбиржи). "
            "Твоя задача — проанализировать отчет о позиционировании игроков (лонги/шорты фондов, производителей и розницы), "
            "сопоставить его с долгосрочной динамикой актива и новостным фоном и сформировать точный, профессиональный "
            "вывод в формате строгого JSON без лишних преамбул."
        )

        user_prompt = f"""АКТИВ: {context.commodity_name} (код: {context.commodity.upper()})
ДАТА ОТЧЕТА: {context.trading_day} (к {context.previous_day}), биржа: {context.source_exchange}

РАСКЛАД ПОЗИЦИЙ ПО ПЛОЩАДКАМ И ГРУППАМ:
{context.sections_summary}

НОВОСТНОЙ И МАКРО-ФОН:
{news_text}

Сформируй JSON со следующими полями:
- "sentiment": одно из: "BULLISH", "BEARISH", "NEUTRAL", "OVERHEATED_BULLISH", "OVERHEATED_BEARISH", "SQUEEZE_RISK"
- "bias_title": емкий аналитический заголовок (1 строка на русском)
- "smart_money_summary": действия крупных фондов/институционалов/производителей (1-2 емких предложения на русском)
- "crowd_bias": действия розницы/клиентов/физлиц (1 предложение на русском)
- "interpretation": структурный смысл текущего перевеса позиций и риска сквиза/разворота (2 предложения на русском)
- "macro_drivers": ключевой макроэкономический драйвер и долгосрочный контекст актива (1-2 предложения на русском)
- "actionable_advice": практическая рекомендация для инвестора/трейдера с риск-менеджментом (1-2 предложения на русском)
- "risk_factors": главный риск для описанного сценария (1 предложение на русском)
"""

        url = f"{GEMINI_API_BASE}/models/{self._analyzer_model}:generateContent"
        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": _with_global_truth_rule(system_prompt)}]},
            "contents": [{"parts": [{"text": user_prompt}]}],
            "generationConfig": {
                "responseMimeType": "application/json",
                "maxOutputTokens": 500,
                "temperature": 0.2,
                "thinkingConfig": {"thinkingBudget": 0},
            },
        }

        try:
            resp = self._post_with_fallback(url, payload)
            if resp is None or resp.status_code != 200:
                logger.warning(
                    "Gemini position analyzer returned HTTP %s",
                    resp.status_code if resp else "None",
                )
                return None

            data = resp.json()
            raw_text = _extract_candidate_text(data)
            if not raw_text:
                return None
            parsed = json.loads(raw_text)

            usage = data.get("usageMetadata", {})
            tokens_used = int(usage.get("totalTokenCount") or 0)
            model_used = str(resp.extensions.get("gemini_model") or self._analyzer_model)

            return AssetPositionAnalysisResult(
                commodity=context.commodity,
                sentiment=str(parsed.get("sentiment") or "NEUTRAL").strip(),
                bias_title=str(parsed.get("bias_title") or "").strip(),
                smart_money_summary=str(parsed.get("smart_money_summary") or "").strip(),
                crowd_bias=str(parsed.get("crowd_bias") or "").strip(),
                interpretation=str(parsed.get("interpretation") or "").strip(),
                macro_drivers=str(parsed.get("macro_drivers") or "").strip(),
                actionable_advice=str(parsed.get("actionable_advice") or "").strip(),
                risk_factors=str(parsed.get("risk_factors") or "").strip(),
                model_used=model_used,
                tokens_used=tokens_used,
            )
        except Exception as ex:
            logger.warning("Gemini position analyzer error for %s: %s", context.commodity, ex)
            return None

    def generate_premarket_briefing(
        self, context: PreMarketBriefingContext
    ) -> PreMarketBriefingResult | None:
        """Synthesize daily pre-market briefing and morning trading compass."""
        if not self.enabled:
            return None

        news_text = "\n".join(
            f"- {a.title} ({a.source})" for a in context.overnight_news[:4]
        ) or "Существенных ночных корпоративных новостей нет."

        corp_text = "\n".join(f"- {e}" for e in context.corporate_events[:4]) or "Плановых отчетов на утро нет."
        macro_text = "\n".join(f"- {e}" for e in context.macro_events[:3]) or "Ключевых макро-релизов до полудня нет."

        system_prompt = (
            "Ты — главный стратег инвестиционной компании по российскому фондовому и срочному рынку (MOEX). "
            "Твоя задача — сформировать емкий, профессиональный 'Утренний компас сессии' перед открытием торгов."
        )

        brent_str = f"{context.brent_price:g}" if context.brent_price is not None else "Н/Д"
        brent_d = _fmt_pct_1(context.brent_change_pct) if context.brent_change_pct is not None else "0.0%"
        gold_str = f"{context.gold_price:g}" if context.gold_price is not None else "Н/Д"
        gold_d = _fmt_pct_1(context.gold_change_pct) if context.gold_change_pct is not None else "0.0%"

        user_prompt = f"""ДАТА: {context.trading_date}
ВНЕШНИЙ ФОН И СЫРЬЕ:
- Нефть Brent: {brent_str} (изм: {brent_d})
- Золото: {gold_str} (изм: {gold_d})
- Азиатские площадки: {context.asia_sentiment or 'смешанная динамика'}
- Фьючерсы США: {context.us_futures_sentiment or 'нейтрально'}

НОЧНЫЕ НОВОСТИ:
{news_text}

СОБЫТИЯ И КАЛЕНДАРЬ:
{corp_text}
{macro_text}

Сформируй JSON со следующими полями:
- "overall_sentiment": строго одно из: "ПОЗИТИВНЫЙ", "НЕГАТИВНЫЙ", "НЕЙТРАЛЬНЫЙ", "СМЕШАННЫЙ"
- "sentiment_headline": емкий заголовок баланса сил (1 строка на русском)
- "key_drivers": список из 2-3 ключевых рыночных драйверов (короткие фразы на русском)
- "focus_sectors": список из 2-3 секторов, где ожидается активность (на русском)
- "risk_factors": список из 1-2 главных рисков утренней сессии (на русском)
- "actionable_summary": практическое резюме для трейдера перед открытием (1-2 предложения на русском)
"""
        url = f"{GEMINI_API_BASE}/models/{self._analyzer_model}:generateContent"
        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": _with_global_truth_rule(system_prompt)}]},
            "contents": [{"parts": [{"text": user_prompt}]}],
            "generationConfig": {
                "responseMimeType": "application/json",
                "maxOutputTokens": 450,
                "temperature": 0.2,
                "thinkingConfig": {"thinkingBudget": 0},
            },
        }

        try:
            resp = self._post_with_fallback(url, payload)
            if resp is None or resp.status_code != 200:
                return None
            data = resp.json()
            raw_text = _extract_candidate_text(data)
            if not raw_text:
                return None
            parsed = json.loads(raw_text)
            usage = data.get("usageMetadata", {})
            tokens_used = int(usage.get("totalTokenCount") or 0)
            model_used = str(resp.extensions.get("gemini_model") or self._analyzer_model)

            return PreMarketBriefingResult(
                trading_date=context.trading_date,
                overall_sentiment=str(parsed.get("overall_sentiment") or "НЕЙТРАЛЬНЫЙ").strip(),
                sentiment_headline=str(parsed.get("sentiment_headline") or "").strip(),
                key_drivers=tuple(str(x).strip() for x in (parsed.get("key_drivers") or [])),
                focus_sectors=tuple(str(x).strip() for x in (parsed.get("focus_sectors") or [])),
                risk_factors=tuple(str(x).strip() for x in (parsed.get("risk_factors") or [])),
                actionable_summary=str(parsed.get("actionable_summary") or "").strip(),
                model_used=model_used,
                tokens_used=tokens_used,
            )
        except Exception as ex:
            logger.warning("Gemini premarket briefing error: %s", ex)
            return None

    def evaluate_retracement_guard(
        self, context: RetracementGuardContext
    ) -> RetracementGuardDecision | None:
        """Check if morning opening gap is caused by corporate shock vs technical."""
        if not self.enabled:
            return None

        news_text = "\n".join(
            f"- {a.title} ({a.source})" for a in context.news_items[:4]
        ) or "Свежих новостей по тикеру за последние 12 часов нет."

        system_prompt = (
            "Ты — риск-менеджер торговой системы утреннего возврата цены (Morning Retracement) на MOEX. "
            "Твоя задача — не допустить вход в сделку на закрытие гэпа, если гэп вызван корпоративным или санкционным шоком "
            "(отмена дивидендов, допэмиссия, санкции, авария, неожиданный убыток), так как при шоке цена продолжит безоткатное движение."
        )

        gap_side = "ВНИЗ" if context.gap_direction.lower() in ("up", "вверх") else "ВВЕРХ"

        user_prompt = f"""ТИКЕР: {context.ticker}
НАПРАВЛЕНИЕ ГЭПА: {gap_side}
РАЗМЕР ГЭПА: {context.gap_pct:.2f}%
ВЕРОЯТНОСТЬ ВОЗВРАТА ПО СТАТИСТИКЕ: {context.model_probability * 100:.0f}%

СВЕЖИЕ НОВОСТИ И СОБЫТИЯ ПО ТИКЕРУ:
{news_text}

Оцени, вызван ли гэп фундаментальным шоком:
Сформируй JSON со следующими полями:
- "is_fundamental_shock": true если гэп вызван реальным шоком/новостью, false если это технический рыночный гэп
- "verdict": строго одно из: "CONFIRMED" (гэп технический, возврат валиден), "WARNING" (есть новостной фон, повышенный риск), "BLOCKED" (сильный корпоративный шок, риск безоткатного тренда, сделка запрещена)
- "shock_reason": в 1 предложении поясни причину гэпа или укажи 'Фундаментальный шок отсутствует'
- "recommendation": краткая рекомендация трейдеру по стопу или размеру позиции (1 предложение)
- "confidence_score": число от 0.0 до 1.0
"""
        url = f"{GEMINI_API_BASE}/models/{self._analyzer_model}:generateContent"
        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": _with_global_truth_rule(system_prompt)}]},
            "contents": [{"parts": [{"text": user_prompt}]}],
            "generationConfig": {
                "responseMimeType": "application/json",
                "maxOutputTokens": 300,
                "temperature": 0.1,
                "thinkingConfig": {"thinkingBudget": 0},
            },
        }

        try:
            resp = self._post_with_fallback(url, payload)
            if resp is None or resp.status_code != 200:
                return None
            data = resp.json()
            raw_text = _extract_candidate_text(data)
            if not raw_text:
                return None
            parsed = json.loads(raw_text)
            usage = data.get("usageMetadata", {})
            tokens_used = int(usage.get("totalTokenCount") or 0)
            model_used = str(resp.extensions.get("gemini_model") or self._analyzer_model)

            return RetracementGuardDecision(
                ticker=context.ticker,
                verdict=str(parsed.get("verdict") or "CONFIRMED").strip().upper(),
                is_fundamental_shock=bool(parsed.get("is_fundamental_shock")),
                shock_reason=str(parsed.get("shock_reason") or "").strip(),
                recommendation=str(parsed.get("recommendation") or "").strip(),
                confidence_score=float(parsed.get("confidence_score") or 0.8),
                model_used=model_used,
                tokens_used=tokens_used,
            )
        except Exception as ex:
            logger.warning("Gemini retracement guard error for %s: %s", context.ticker, ex)
            return None

    def analyze_loss_attribution(
        self, context: LossAttributionContext
    ) -> LossAttributionResult | None:
        """Run post-mortem analysis for a losing signal."""
        if not self.enabled:
            return None

        news_text = "\n".join(
            f"- {a.title} ({a.source})" for a in context.subsequent_news[:3]
        ) or "В период удержания позиции явных новостей не зафиксировано."

        system_prompt = (
            "Ты — квант-аналитик по аудиту точности торговых сигналов. "
            "Твоя задача — провести объективный постмортем убыточного сигнала (Loss Attribution) для выявления причин стоп-лосса."
        )

        user_prompt = f"""СИГНАЛ: ID {context.signal_id} по {context.ticker}
ТИП СИГНАЛА: {context.signal_type}
НАПРАВЛЕНИЕ: {context.direction}
ВХОД: {context.entry_price}, ВЫХОД: {context.exit_price} (убыток: {context.loss_pct:.2f}%)
ГОРИЗОНТ: {context.horizon_seconds} сек
НОВОСТИ ПОСЛЕ СИГНАЛА:
{news_text}
КОНТЕКСТ РЫНКА: {context.market_context or 'Стандартная сессия'}

Сформируй JSON со следующими полями:
- "category": строго одно из: "NEWS_SHOCK", "MARKET_PULLBACK", "LOW_LIQUIDITY_SLIPPAGE", "TREND_EXHAUSTION", "FALSE_BREAKOUT", "OTHER"
- "category_ru": понятное название категории на русском (например 'Резкий новостной разворот', 'Общерыночная коррекция')
- "root_cause": точная причина срабатывания стопа (1-2 предложения на русском)
- "is_preventable": true если убыток можно было предотвратить предсигнальным фильтром, иначе false
- "calibration_suggestion": практический совет для калибровки детектора (1 предложение на русском)
"""
        url = f"{GEMINI_API_BASE}/models/{self._analyzer_model}:generateContent"
        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": _with_global_truth_rule(system_prompt)}]},
            "contents": [{"parts": [{"text": user_prompt}]}],
            "generationConfig": {
                "responseMimeType": "application/json",
                "maxOutputTokens": 300,
                "temperature": 0.2,
                "thinkingConfig": {"thinkingBudget": 0},
            },
        }

        try:
            resp = self._post_with_fallback(url, payload)
            if resp is None or resp.status_code != 200:
                return None
            data = resp.json()
            raw_text = _extract_candidate_text(data)
            if not raw_text:
                return None
            parsed = json.loads(raw_text)
            usage = data.get("usageMetadata", {})
            tokens_used = int(usage.get("totalTokenCount") or 0)
            model_used = str(resp.extensions.get("gemini_model") or self._analyzer_model)

            return LossAttributionResult(
                signal_id=context.signal_id,
                category=str(parsed.get("category") or "OTHER").strip(),
                category_ru=str(parsed.get("category_ru") or "Рыночный шум").strip(),
                root_cause=str(parsed.get("root_cause") or "").strip(),
                is_preventable=bool(parsed.get("is_preventable")),
                calibration_suggestion=str(parsed.get("calibration_suggestion") or "").strip(),
                model_used=model_used,
                tokens_used=tokens_used,
            )
        except Exception as ex:
            logger.warning("Gemini loss attribution error for %s: %s", context.signal_id, ex)
            return None

    def interpret_derivatives_anomaly(
        self, context: DerivativesAnomalyContext
    ) -> DerivativesAnomalyResult | None:
        """Interpret term structure, calendar spread or basis anomaly."""
        if not self.enabled:
            return None

        system_prompt = (
            "Ты — ведущий трейдер по срочному рынку (деривативы MOEX: фьючерсы на акции, валюты, сырье, индексы). "
            "Твоя задача — перевести математическую дислокацию кривой или спреда в прикладную рыночную логику и сетап."
        )

        user_prompt = f"""СЕРИЯ / ИНСТРУМЕНТ: {context.chain_id} (тикер: {context.ticker})
ТИП АНОМАЛИИ: {context.signal_type}
МЕТРИКА: значение {context.metric_value:g}, baseline {context.baseline_value:g}, z-score {_fmt_num_2(context.z_score)}
КОНТРАКТЫ: ближний {context.front_contract or 'H1'}, дальний {context.back_contract or 'H2'}

Сформируй JSON со следующими полями:
- "anomaly_title": емкое русское название аномалии (например 'Расширение календарного спреда', 'Инверсия кривой / бэквордация')
- "market_driver": вероятная экономическая причина (ставка ЦБ, дефицит физического актива, дивиденды, налоги) (1-2 предложения на русском)
- "trade_setup": торговый сетап (календарный арбитраж, кэрри, покупка/продажа спреда) (1-2 предложения на русском)
- "risk_assessment": ключевой риск данной конструкции (1 предложение на русском)
- "confidence_score": число от 0.0 до 1.0
"""
        url = f"{GEMINI_API_BASE}/models/{self._analyzer_model}:generateContent"
        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": _with_global_truth_rule(system_prompt)}]},
            "contents": [{"parts": [{"text": user_prompt}]}],
            "generationConfig": {
                "responseMimeType": "application/json",
                "maxOutputTokens": 350,
                "temperature": 0.2,
                "thinkingConfig": {"thinkingBudget": 0},
            },
        }

        try:
            resp = self._post_with_fallback(url, payload)
            if resp is None or resp.status_code != 200:
                return None
            data = resp.json()
            raw_text = _extract_candidate_text(data)
            if not raw_text:
                return None
            parsed = json.loads(raw_text)
            usage = data.get("usageMetadata", {})
            tokens_used = int(usage.get("totalTokenCount") or 0)
            model_used = str(resp.extensions.get("gemini_model") or self._analyzer_model)

            return DerivativesAnomalyResult(
                chain_id=context.chain_id,
                anomaly_title=str(parsed.get("anomaly_title") or context.signal_type).strip(),
                market_driver=str(parsed.get("market_driver") or "").strip(),
                trade_setup=str(parsed.get("trade_setup") or "").strip(),
                risk_assessment=str(parsed.get("risk_assessment") or "").strip(),
                confidence_score=float(parsed.get("confidence_score") or 0.8),
                model_used=model_used,
                tokens_used=tokens_used,
            )
        except Exception as ex:
            logger.warning("Gemini derivatives interpretation error for %s: %s", context.chain_id, ex)
            return None

    def check_dividend_gap(
        self, context: DividendGapContext
    ) -> DividendGapDecision | None:
        """Check whether price drop is an expected ex-dividend gap."""
        if not self.enabled:
            return None

        news_text = "\n".join(
            f"- {a.title} ({a.source})" for a in context.news_items[:3]
        ) or "Новостей по тикеру не обнаружено."

        system_prompt = (
            "Ты — аналитик дивидендного календаря российского фондового рынка (MOEX). "
            "Твоя задача — определить, является ли зафиксированное падение котировок плановой дивидендной отсечкой (экс-дивидендный день)."
        )

        user_prompt = f"""ТИКЕР: {context.ticker}
ИЗМЕНЕНИЕ ЦЕНЫ: {_fmt_pct_2(context.price_change_pct)}
ДАТА СОБЫТИЯ: {context.event_date}
НОВОСТИ ПО ЭМИТЕНТУ:
{news_text}

Сформируй JSON со следующими полями:
- "is_dividend_gap": true если падение совпадает с дивидендной отсечкой, иначе false
- "dividend_rub": ориентировочный размер дивиденда на акцию в рублях (число или null)
- "yield_pct": ориентировочная дивидендная доходность в % (число или null)
- "should_suppress_short": true если это дивидендный гэп и импульсные сигналы на шорт нужно подавить, иначе false
- "explanation": краткое пояснение ситуации (1-2 предложения на русском)
- "confidence_score": число от 0.0 до 1.0
"""
        url = f"{GEMINI_API_BASE}/models/{self._analyzer_model}:generateContent"
        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": _with_global_truth_rule(system_prompt)}]},
            "contents": [{"parts": [{"text": user_prompt}]}],
            "generationConfig": {
                "responseMimeType": "application/json",
                "maxOutputTokens": 250,
                "temperature": 0.1,
                "thinkingConfig": {"thinkingBudget": 0},
            },
        }

        try:
            resp = self._post_with_fallback(url, payload)
            if resp is None or resp.status_code != 200:
                return None
            data = resp.json()
            raw_text = _extract_candidate_text(data)
            if not raw_text:
                return None
            parsed = json.loads(raw_text)
            usage = data.get("usageMetadata", {})
            tokens_used = int(usage.get("totalTokenCount") or 0)
            model_used = str(resp.extensions.get("gemini_model") or self._analyzer_model)

            is_div = bool(parsed.get("is_dividend_gap"))
            div_val = parsed.get("dividend_rub")
            yield_val = parsed.get("yield_pct")
            return DividendGapDecision(
                ticker=context.ticker,
                is_dividend_gap=is_div,
                dividend_rub=float(div_val) if div_val is not None else None,
                yield_pct=float(yield_val) if yield_val is not None else None,
                should_suppress_short=bool(parsed.get("should_suppress_short", is_div)),
                explanation=str(parsed.get("explanation") or "").strip(),
                confidence_score=float(parsed.get("confidence_score") or 0.8),
                model_used=model_used,
                tokens_used=tokens_used,
            )
        except Exception as ex:
            logger.warning("Gemini dividend gap check error for %s: %s", context.ticker, ex)
            return None

    def synthesize_breaking_news(
        self,
        context: BreakingNewsLlmContext,
    ) -> BreakingNewsDigestResult | None:
        """Synthesize concise Russian thesis bullets and market impact for a breaking-news cluster."""
        if not self.enabled or not context.source_excerpts:
            return None

        sources_block = "\n\n".join(
            (
                f"[{exc.source}]\n"
                + (f"Заголовок: {exc.title}\n" if exc.title else "")
                + (f"Текст: {exc.text}" if exc.text else "Текст: (доступен только заголовок)")
            )
            for exc in context.source_excerpts
        )
        meta_lines: list[str] = [f"Текущая дата: {datetime.now(tz=ZoneInfo('Europe/Moscow')).strftime('%d.%m.%Y')} МСК"]
        if context.cluster.tickers:
            meta_lines.append("Теги инструментов: " + ", ".join(context.cluster.tickers[:6]))
        if context.linked_move_note:
            meta_lines.append(f"Реакция рынка (5м): {context.linked_move_note}")
        if context.position_warning:
            meta_lines.append(context.position_warning)
        if context.market_context_lines:
            meta_lines.append("Актуальные котировки MOEX:")
            meta_lines.extend(f"- {ln}" for ln in context.market_context_lines[:5])
        meta_block = "\n".join(meta_lines) if meta_lines else "Дополнительных рыночных данных нет."

        system_prompt = (
            "Ты — финансовый редактор и трейдер российского рынка (MOEX: акции, фьючерсы FORTS, сырьё, валюта).\n"
            "Твоя задача — прочитать все переданные источники новости (в том числе если несколько заметок "
            "объединены в один кластер), выжать самую суть БЕЗ воды и кратко объяснить, что важно для рынка.\n"
            "ПРАВИЛА:\n"
            "1. Используй ТОЛЬКО факты, числа и детали из переданных источников и котировок. НЕ выдумывай цены, "
            "даты или несуществующие тикеры.\n"
            "2. Если объединены несколько источников — соедини их уникальные факты и цифры в общих тезисах, "
            "не теряя ни один значимый угол. Если в кластер попали разные события — прямо упомяни оба кратко.\n"
            "3. Пиши по-русски, сухо, по делу, языком трейдера. Никаких префиксов вроде 'Срочная новость'.\n"
            "3а. НЕ выдавай исторические факты, обзоры или события прошлых месяцев за происходящие сегодня — сохраняй реальную дату и контекст события.\n"
            "4. Ответ — строго валидный JSON без Markdown-обёртки."
        )
        user_prompt = f"""ИСТОЧНИКИ НОВОСТИ:
{sources_block}

КОНТЕКСТ РЫНКА:
{meta_block}

Верни JSON строго со следующими полями:
- "headline_ru": string (ёмкий фактический заголовок до 120 символов, без префикса "Срочная новость")
- "bullets_ru": list[string] (2-3 коротких тезиса до 140 символов каждый: конкретные цифры, причины, детали из всех источников, без повторения заголовка слово в слово)
- "market_impact_ru": string (1-2 коротких предложения: что важно для трейдеров MOEX — какие инструменты/секторы/сырьё под влиянием, вероятное направление или риск, за чем следить)
- "direction_hint": string ("BULLISH" | "BEARISH" | "MIXED" | "NEUTRAL")
"""
        url = f"{GEMINI_API_BASE}/models/{self._analyzer_model}:generateContent"
        is_pro_model = "pro" in self._analyzer_model.lower()
        gen_cfg: dict[str, Any] = {
            "responseMimeType": "application/json",
            "maxOutputTokens": 1400 if is_pro_model else 900,
            "temperature": 0.15,
            "thinkingConfig": {"thinkingBudget": 256 if is_pro_model else 0},
        }
        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": _with_global_truth_rule(system_prompt)}]},
            "contents": [{"parts": [{"text": user_prompt}]}],
            "generationConfig": gen_cfg,
        }
        try:
            resp = self._post_with_fallback(url, payload)
            if resp is None or resp.status_code != 200:
                logger.warning(
                    "Gemini breaking-news digest returned HTTP %s",
                    resp.status_code if resp else "None",
                )
                return None
            data = resp.json()
            raw_text = _extract_candidate_text(data)
            if not raw_text:
                return None
            parsed = json.loads(raw_text)
            if not isinstance(parsed, dict):
                return None
            usage = data.get("usageMetadata", {})
            tokens_used = int(usage.get("totalTokenCount") or 0)
            model_used = str(resp.extensions.get("gemini_model") or self._analyzer_model)
            raw_bullets = parsed.get("bullets_ru")
            bullets = (
                tuple(truncate_text_ellipsis(str(b), 180) for b in raw_bullets if str(b).strip())[:3]
                if isinstance(raw_bullets, (list, tuple))
                else ()
            )
            market_impact = truncate_text_ellipsis(str(parsed.get("market_impact_ru") or ""), 420)
            if not bullets and not market_impact:
                return None
            headline_ru = truncate_text_ellipsis(str(parsed.get("headline_ru") or ""), 160)
            direction = str(parsed.get("direction_hint") or "NEUTRAL").strip().upper()
            if direction not in {"BULLISH", "BEARISH", "MIXED", "NEUTRAL"}:
                direction = "NEUTRAL"
        except Exception as ex:
            logger.warning("Gemini breaking-news digest error: %s", ex)
            return None
        else:
            return BreakingNewsDigestResult(
                headline_ru=headline_ru,
                bullets_ru=bullets,
                market_impact_ru=market_impact,
                direction_hint=direction,
                model_used=model_used,
                tokens_used=tokens_used,
            )

    def _post_with_fallback(
        self, url: str, payload: dict[str, Any]
    ) -> httpx.Response | None:
        """Post request with fallback in case thinkingConfig is rejected or model quota exceeded."""
        headers = {"x-goog-api-key": self._api_key}
        if time.monotonic() < self._retry_after:
            return None
        deadline = time.monotonic() + self._timeout

        current_model = self._analyzer_model
        match = re.search(r"/models/([^:]+):generateContent", url)
        if match:
            current_model = match.group(1)

        models_to_try = [current_model]
        fallbacks = (
            _PRO_FALLBACK_MODELS
            if "pro" in current_model.lower()
            else _FLASH_FALLBACK_MODELS
        )
        for fb in fallbacks:
            if fb not in models_to_try:
                models_to_try.append(fb)

        for model in models_to_try:
            target_url = (
                re.sub(r"/models/[^:]+:generateContent", f"/models/{model}:generateContent", url)
                if match
                else url
            )
            curr_payload = dict(payload)
            if "thinkingConfig" in curr_payload.get("generationConfig", {}):
                gen_cfg = dict(curr_payload.get("generationConfig", {}))
                if "lite" in model.lower():
                    gen_cfg.pop("thinkingConfig", None)
                elif "pro" in model.lower() and gen_cfg.get("responseMimeType") == "application/json":
                    tc = dict(gen_cfg.get("thinkingConfig") or {})
                    if tc.get("thinkingBudget") == 0:
                        tc["thinkingBudget"] = 256
                        gen_cfg["thinkingConfig"] = tc
                    if int(gen_cfg.get("maxOutputTokens") or 0) < 1200:
                        gen_cfg["maxOutputTokens"] = 1400
                curr_payload["generationConfig"] = gen_cfg

            for attempt in range(2):
                try:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return None
                    resp = self._client.post(
                        target_url, headers=headers, json=curr_payload, timeout=remaining
                    )
                    if resp.status_code >= 400:
                        try:
                            error = resp.json().get("error", {})
                        except ValueError:
                            error = {}
                        status = str(error.get("status", ""))
                        message = str(error.get("message", "")).replace(self._api_key, "[REDACTED]")[:300]
                        logger.warning("Gemini model %s HTTP %s %s: %s", model, resp.status_code, status, message)
                        if status == "FAILED_PRECONDITION" or resp.status_code in {401, 403}:
                            self._retry_after = time.monotonic() + 60
                            return resp
                    if resp.status_code == 400 and "thinkingConfig" in curr_payload.get("generationConfig", {}):
                        curr_payload = dict(curr_payload)
                        gen_cfg = dict(curr_payload.get("generationConfig", {}))
                        gen_cfg.pop("thinkingConfig", None)
                        curr_payload["generationConfig"] = gen_cfg
                        resp = self._client.post(
                            target_url, headers=headers, json=curr_payload,
                            timeout=max(0.1, deadline - time.monotonic()),
                        )
                    if resp.status_code == 200:
                        resp.extensions["gemini_model"] = model
                        return resp
                    if resp.status_code == 503 and attempt == 0:
                        logger.warning("Gemini model %s returned HTTP 503, retrying in 1.5s...", model)
                        time.sleep(1.5)
                        continue
                    if resp.status_code in {429, 404, 503}:
                        logger.warning(
                            "Gemini model %s returned HTTP %s, trying fallback...",
                            model,
                            resp.status_code,
                        )
                        break
                except httpx.RequestError as ex:
                    logger.warning("Gemini POST failed for %s: %s", model, type(ex).__name__)
                    break
                else:
                    return resp
        self._retry_after = time.monotonic() + 30
        return None
