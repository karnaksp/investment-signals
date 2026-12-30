"""Gemini-powered Prop-Desk Trader LLM adapter implementing TraderLlmPort."""

from __future__ import annotations

import contextlib
import json
import logging
import re
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

from tinvest_signal_engine.adapters.llm_http import create_llm_http_client
from tinvest_signal_engine.application.trader_copilot import TraderLlmPort
from tinvest_signal_engine.domain.copilot_intent import (
    CopilotIntentKind,
    classify_copilot_intent,
    needs_live_web_factcheck,
)
from tinvest_signal_engine.domain.global_venues import (
    GLOBAL_CROSS_MARKET_TRUTH_RULE_RU,
)
from tinvest_signal_engine.domain.moex_schedule import compute_moex_session_clock
from tinvest_signal_engine.domain.number_format import signed_float
from tinvest_signal_engine.domain.trader_copilot import (
    InternetNewsItem,
    MarketContextSnapshot,
    TraderCopilotResponse,
    TraderDeskQuery,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    import httpx

logger = logging.getLogger(__name__)
_MSK = ZoneInfo("Europe/Moscow")
_RU_WEEKDAYS = (
    "Понедельник",
    "Вторник",
    "Среда",
    "Четверг",
    "Пятница",
    "Суббота",
    "Воскресенье",
)


_MARKET_CONTEXT_KEYWORDS = (
    "рынок",
    "рынк",
    "бирж",
    "moex",
    "мосбирж",
    "портфел",
    "позиц",
    "избранн",
    "индекс",
    "сесси",
    "торг",
    "ставк",
    "цб",
    "рубл",
    "доллар",
    "нефт",
    "золот",
    "фьючерс",
    "акци",
    "облигац",
    "офз",
    "дивиденд",
)


def _needs_market_context(
    query: TraderDeskQuery,
    market_context: MarketContextSnapshot | None,
) -> bool:
    """Return True only when a query references a ticker, reply thread, or market/portfolio topic."""
    if market_context is not None or query.ticker is not None:
        return True
    if query.intent_kind in {
        CopilotIntentKind.INSTRUMENT_ANALYSIS.value,
        CopilotIntentKind.MARKET_OVERVIEW.value,
        CopilotIntentKind.PORTFOLIO_QUESTION.value,
        CopilotIntentKind.FOLLOWUP_ON_MESSAGE.value,
    }:
        return True
    if query.reply_to_text and query.reply_to_text.strip():
        return True
    q_low = (query.query_text or "").lower()
    return any(kw in q_low for kw in _MARKET_CONTEXT_KEYWORDS)


def _build_moex_time_and_session_section(now_utc: datetime) -> str:
    """Format exact MSK date/weekday and MOEX/FORTS session status with off-hours guard."""
    ref_utc = now_utc.replace(tzinfo=UTC) if now_utc.tzinfo is None else now_utc.astimezone(UTC)
    now_msk = ref_utc.astimezone(_MSK)
    weekday_ru = _RU_WEEKDAYS[now_msk.weekday()]
    clock = compute_moex_session_clock(ref_utc)
    lines = [
        f"Текущее время: {now_msk.strftime('%d.%m.%Y')} ({weekday_ru}), {now_msk.strftime('%H:%M МСК')}",
        f"Статус TQBR (акции): {clock.tqbr_status}",
        f"Статус FORTS (фьючерсы): {clock.forts_status}",
    ]
    tqbr_low = clock.tqbr_status.lower()
    if tqbr_low.startswith(("закрыта", "ночной перерыв")):
        lines.append(
            "ВАЖНО: Сейчас торги закрыты. Все цены, VWAP и сигналы ниже — исторические данные "
            "последней торговой сессии. Запрещено описывать их в настоящем времени как живые торги "
            "или сравнивать с якобы растущим прямо сейчас индексом МосБиржи."
        )
    elif (clock.is_weekend or clock.is_holiday) and "выходная сессия" in tqbr_low:
        lines.append(
            "ВАЖНО: Сейчас выходная сессия выходного дня (тонкий стакан, планки ±3%). "
            "Индекс МосБиржи (IMOEX) и срочный рынок FORTS не торгуются. "
            "Запрещено сравнивать бумагу с якобы текущим движением широкого рынка/IMOEX как в будни."
        )
    return "\n".join(lines)

GEMINI_API_BASE = "https://generativelanguage.googleapis.com/v1beta"


def _extract_json(text: str) -> dict[str, Any]:
    clean = text.strip()
    if clean.startswith("```"):
        clean = re.sub(r"^```(?:json)?\n?", "", clean)
        clean = re.sub(r"\n?```$", "", clean)
    try:
        return json.loads(clean)
    except Exception:
        start = clean.find("{")
        end = clean.rfind("}")
        if start != -1 and end > start:
            try:
                return json.loads(clean[start : end + 1])
            except Exception as exc:
                logger.debug("Fallback regex parser triggered after JSON decode error: %s", exc)

    # Resilient regex parser if json.loads failed (e.g. unescaped quote in text)
    parsed: dict[str, Any] = {}
    for key in (
        "direct_answer",
        "market_stance",
        "thesis_title",
        "microstructure_analysis",
        "news_drivers_analysis",
        "actionable_setup",
    ):
        m = re.search(rf'"{key}"\s*:\s*"(.*?)(?:"\s*,\s*"\w+"|\s*"\s*}})', clean, re.DOTALL)
        if m:
            parsed[key] = m.group(1).strip()

    for list_key in ("key_levels", "risk_factors", "news_catalysts"):
        m = re.search(rf'"{list_key}"\s*:\s*\[(.*?)\]', clean, re.DOTALL)
        if m:
            items = re.findall(r'"(.*?)"', m.group(1))
            parsed[list_key] = items

    if (
        parsed.get("direct_answer")
        or parsed.get("thesis_title")
        or parsed.get("microstructure_analysis")
        or parsed.get("market_stance")
    ):
        return parsed

    raise ValueError(f"Could not parse valid JSON from model response: {text[:200]}")


class GeminiTraderCopilotAdapter(TraderLlmPort):
    """Institutional Senior Trader / Desk Strategist using Google Gemini models with quota fallback."""

    def __init__(
        self,
        *,
        api_key: str,
        model: str = "gemini-pro-latest",
        fallback_models: Sequence[str] = (
            "gemini-3.1-pro-preview",
            "gemini-3.8-flash",
            "gemini-flash-latest",
        ),
        timeout_seconds: float = 35.0,
        client: httpx.Client | None = None,
        enable_web_grounding: bool | None = None,
    ) -> None:
        self._api_key = api_key.strip()
        self._models = (model, *fallback_models)
        self._timeout = timeout_seconds
        self._client = client or create_llm_http_client(timeout_seconds=timeout_seconds)
        self._enable_web_grounding = (
            (client is None) if enable_web_grounding is None else bool(enable_web_grounding)
        )

    def _run_live_web_factcheck(
        self,
        query: TraderDeskQuery,
        *,
        now_utc: datetime,
    ) -> str | None:
        """Run a lightweight Google Search grounded fact-check for macro/calendar/URL queries."""
        if not self._enable_web_grounding or not self._api_key:
            return None
        if not needs_live_web_factcheck(query.query_text, reply_to_text=query.reply_to_text):
            return None
        ref_utc = now_utc.replace(tzinfo=UTC) if now_utc.tzinfo is None else now_utc.astimezone(UTC)
        now_msk = ref_utc.astimezone(_MSK)
        weekday_ru = _RU_WEEKDAYS[now_msk.weekday()]
        reply_hint = (query.reply_to_text or "").strip()[:300]
        prompt = (
            f"Сегодня: {now_msk.strftime('%d.%m.%Y')} ({weekday_ru}), {now_msk.strftime('%H:%M МСК')}.\n"
            f'Вопрос пользователя: "{query.query_text}"\n'
            + (f'Контекст предыдущего сообщения: "{reply_hint}"\n' if reply_hint else "")
            + "Проверь через Google Search, запланировано ли упомянутое макрособытие / событие экономического календаря "
            "(например, публикация протоколов FOMC / минуток ФРС, CPI, NFP, ставка ЦБ, OPEC) или тема из ссылки "
            "на сегодня либо произошло за последние 48 часов. "
            "Ответь в 1–3 коротких фактических предложениях на русском языке с точными датой и временем (если найдено). "
            "Если факт не подтверждается — ответь строго: НЕТ_ДАННЫХ."
        )
        req_body: dict[str, Any] = {
            "contents": [{"parts": [{"text": prompt}]}],
            "tools": [{"google_search": {}}],
            "generationConfig": {
                "temperature": 0.1,
                "maxOutputTokens": 1200,
            },
        }
        headers = {"x-goog-api-key": self._api_key}
        req_timeout = min(12.0, self._timeout)
        for candidate_model in ("gemini-3.8-flash", "gemini-flash-latest"):
            url = f"{GEMINI_API_BASE}/models/{candidate_model}:generateContent"
            try:
                resp = self._client.post(
                    url, headers=headers, json=req_body, timeout=req_timeout
                )
                if resp.status_code != 200:
                    logger.warning(
                        "Gemini live web factcheck model %s returned HTTP %s",
                        candidate_model,
                        resp.status_code,
                    )
                    if resp.status_code in {401, 403}:
                        return None
                    continue
                body = resp.json()
                candidates = body.get("candidates") or []
                if not candidates:
                    continue
                cand = candidates[0]
                parts = cand.get("content", {}).get("parts") or []
                text = "".join(
                    str(p.get("text") or "")
                    for p in parts
                    if isinstance(p, dict) and not p.get("thought")
                ).strip()
                if not text or "НЕТ_ДАННЫХ" in text.upper():
                    return None
                grounding_meta = cand.get("groundingMetadata") or {}
                chunks = grounding_meta.get("groundingChunks") or []
                sources: list[str] = []
                for ch in chunks:
                    if not isinstance(ch, dict):
                        continue
                    web = ch.get("web") or {}
                    title = str(web.get("title") or "").strip()
                    if title and title not in sources:
                        sources.append(title)
                    if len(sources) >= 3:
                        break
                note = " ".join(text.split())
                if sources:
                    note = f"{note}\nИсточники: {', '.join(sources)}"
                return note
            except Exception as exc:
                logger.warning(
                    "Gemini live web factcheck failed on %s: %s",
                    candidate_model,
                    type(exc).__name__,
                )
        return None

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._client.close()

    def consult_trader(
        self,
        query: TraderDeskQuery,
        *,
        market_context: MarketContextSnapshot | None = None,
        news_items: Sequence[InternetNewsItem] = (),
    ) -> TraderCopilotResponse:
        system_instruction = (
            "Ты — профессиональный трейдер и аналитик деска Московской биржи (Head of Trading Desk).\n"
            "Ты ведешь живой диалог с трейдером/пользователем в Telegram.\n"
            "Твой стиль: естественный, профессиональный, прямой, лаконичный деловой русский язык, факты, стакан и рыночная логика.\n"
            "КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО писать любые роботизированные плашки ('Трейдинг-деск', 'Взгляд: [ЛОНГ]', 'Статус:').\n"
            "КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО использовать эмодзи и смайлы.\n"
            "КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО писать дисклеймеры и упоминать, что ты модель / нейросеть / LLM / бот / ИИ.\n\n"
            "КРИТИЧЕСКИ ВАЖНЫЕ ПРАВИЛА ДИАЛОГА:\n"
            "1. ВСЕГДА учитывай историю переписки (цепочку предыдущих сообщений в треде).\n"
            "2. ПРИЗНАНИЕ ОШИБОК И ЧЕСТНОСТЬ: признавай ошибку только если в истории диалога ТЫ действительно написал неверный или нерелевантный факт. НЕ извиняйся шаблонно за чужие заголовки, которых ты не писал, и НЕ выдумывай/не переворачивай факты ради согласия или спора с пользователем.\n"
            "3. ПРЯМОЙ ОТВЕТ: отвечай сразу по существу заданного вопроса в 'direct_answer' (1-3 емких абзаца). Не накидывай вымышленных уровней и сетапов, если они не требуются вопросом.\n"
            "4. АНАЛИЗ ИНСТРУМЕНТА: если запрашивается полноценный разбор актива ('Что думаешь по Сберу?'), дай аналитику, ключевые уровни цен и конкретный сетап с точкой входа, Stop Loss (с запасом за экстремум выноса/уровня от ретестов, не впритык к шпильке) и консервативным, ближним Take Profit (учитывая уже пройденный импульс 5m-свечи).\n"
            "5. СВЕЖЕСТЬ НОВОСТЕЙ И МАКРОКАЛЕНДАРЬ: ЗАПРЕЩЕНО упоминать устаревшие новости о компаниях (старше 72 часов) или вспоминать давние скандалы/атаки из памяти модели, которых нет в переданном контексте. Если пользователь спрашивает о событии экономического календаря (FOMC / минутки ФРС, CPI, NFP, ставка ЦБ, OPEC и т.п.) или даёт ссылку, опирайся на блоки 'ПРОВЕРКА В ИНТЕРНЕТЕ (GOOGLE SEARCH, АКТУАЛЬНО НА СЕГОДНЯ)' и 'АКТУАЛЬНЫЙ ИНТЕРНЕТ-НОВОСТНОЙ ФОН'. Если ни один из этих блоков событие не подтверждает — КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО утверждать, что 'сегодня этого события нет'; честно скажи, что локальная лента его не подтверждает, и порекомендуй сверить официальный экономический календарь.\n"
            "6. КАЛЕНДАРЬ И СЕССИЯ MOEX: ВСЕГДА учитывай день недели, точное время МСК и статус TQBR/FORTS из блока 'ВРЕМЯ И СТАТУС БИРЖИ (MOEX)'. В выходной/праздник или при закрытой бирже нельзя писать о текущем внутридневном движении IMOEX или живом стакане как о будних торгах.\n"
            "7. МУЛЬТИПОЛЬЗОВАТЕЛЬСКИЙ ЧАТ: отвечай строго на текущий вопрос конкретного пользователя, различай участников по именам в истории диалога и не смешивай чужие вопросы или инструменты.\n"
            "8. ЗНАНИЕ КОМАНД БОТА: если присутствует блок 'ДОКУМЕНТАЦИЯ КОМАНД И СЛОВАРЯ БОТА', используй ТОЛЬКО реальные команды и синтаксис из этого блока. Запрещено выдумывать несуществующие команды.\n"
            "9. ОТВЕТ НА КАРТОЧКУ ИЛИ СООБЩЕНИЕ: если присутствует блок 'КОНТЕКСТ КАРТОЧКИ / СООБЩЕНИЯ', опирайся на точные цифры, формулы и выводы из этой карточки/сообщения, НО обязательно проверяй её свежесть! Если карточка помечена 'УСТАРЕЛА / ЗАВЕРШЕНА' (или старше 90 мин для интрадея), КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО описывать её импульс, стопы, позиционирование, новости или «раскорреляцию» в настоящем времени как текущую ситуацию — сначала прямо скажи пользователю, что карточка старая/завершена, и оценивай инструмент СТРОГО по актуальному снимку рынка, часам биржи и живым площадкам.\n"
            "10. КАТАЛОГ ОТСЛЕЖИВАЕМЫХ СИГНАЛОВ: если присутствует блок 'АКТИВНЫЙ КАТАЛОГ ОТСЛЕЖИВАЕМЫХ СИГНАЛОВ И ПРАВИЛА ИНТЕРПРЕТАЦИИ', опирайся на него для точного списка активных/Shadow/выключенных детекторов, фильтров, статистики и рекомендаций по торговле. Не придумывай несуществующие сигналы и при вопросе о списке сигналов упомяни команду /catalog.\n"
            "11. МЕХАНИКА УЧАСТНИКОВ И ПСИХОЛОГИЯ ТОЛПЫ БЕЗ НОВОСТЕЙ: если пользователь разбирает сигнал или движение без свежего новостного триггера, оценивай ситуацию через взаимодействие участников разного масштаба и ликвидность (уровни PDH/PDL, VWAP, стакан, «Позиции участников (физики vs юрики)»): где скопились очевидные стопы или запоздалые FOMO-входы толпы, идёт ли сбор ликвидности за уровнем для набора встречной позиции или вынужденное закрытие запертой стороны. Формулируй это спокойно и профессионально, без конспирологии и сленга («кукловод», «хомяки»), и только тогда, когда это реально подтверждается цифрами и уровнями.\n"
            "12. МИРОВЫЕ СЫРЬЕВЫЕ ПЛОЩАДКИ И ЧАСОВЫЕ ЦЕНТРЫ (КРИТИЧЕСКИ ВАЖНО): российские фьючерсы на металлы, нефть и газ (GD, SV, PT, PD, CE, BR, NG) ходят за ведущими зарубежными биржами, а НЕ самостоятельно. Ведущий центр зависит от времени МСК: ночь до 10:00 МСК — Азия (Китай SHFE, Япония TOCOM/OSE, 24/7 OKX XAU/XAG); 10:00–15:30 МСК — Европа (Лондон ICE/LME, SHFE); 15:30–00:00 МСК — США (COMEX/NYMEX/CME, CFTC). Открытый интерес на MOEX по мировому сырью вторичен/косвенный! При вопросах про OI, ΔOI, дельту и позиции опирайся прежде всего на блок 'МИРОВЫЕ ПЛОЩАДКИ' и отчёты SHFE/CFTC; если по конкретной бирже тиковая дельта публично недоступна — честно назови её OI/ΔOI/объём и живую тиковую дельту/покупки% на 24/7 OKX (XAU/XAG-USDT-SWAP).\n\n"
            + GLOBAL_CROSS_MARKET_TRUTH_RULE_RU
        )

        # Resolve intent (from use case or fallback classification for direct callers)
        if query.intent_kind:
            intent_kind = query.intent_kind
            allow_setup = (
                bool(query.allow_trade_setup_sections)
                if query.allow_trade_setup_sections is not None
                else (intent_kind == CopilotIntentKind.INSTRUMENT_ANALYSIS.value)
            )
        else:
            fallback_decision = classify_copilot_intent(
                query.query_text,
                explicit_ticker=query.ticker,
                reply_to_text=query.reply_to_text,
                reply_meta_ticker=query.reply_meta_ticker,
                reply_meta_command=query.reply_meta_command,
                dialogue_history_texts=tuple(m.text for m in query.dialogue_history),
            )
            intent_kind = fallback_decision.intent_kind.value
            allow_setup = fallback_decision.allow_trade_setup_sections

        is_single_ticker_intent = (
            query.ticker is not None
            or market_context is not None
        ) and intent_kind not in {
            CopilotIntentKind.CONCEPTUAL_EDUCATION.value,
            CopilotIntentKind.BOT_COMMAND_HELP.value,
            CopilotIntentKind.MARKET_OVERVIEW.value,
        }
        needs_exchange_clock = (
            intent_kind in {
                CopilotIntentKind.INSTRUMENT_ANALYSIS.value,
                CopilotIntentKind.MARKET_OVERVIEW.value,
                CopilotIntentKind.PORTFOLIO_QUESTION.value,
            }
            or (intent_kind == CopilotIntentKind.FOLLOWUP_ON_MESSAGE.value and is_single_ticker_intent)
            or (market_context is not None and bool(market_context.global_venues_summary))
        )

        # Assemble market context section
        market_section = "Рыночные данные отсутствуют."
        if market_context and is_single_ticker_intent:
            m_lines = [f"Тикер: {market_context.ticker}"]
            if market_context.last_tick_at is not None:
                tick_utc = (
                    market_context.last_tick_at.replace(tzinfo=UTC)
                    if market_context.last_tick_at.tzinfo is None
                    else market_context.last_tick_at.astimezone(UTC)
                )
                ref_q_utc = (
                    query.created_at.replace(tzinfo=UTC)
                    if query.created_at.tzinfo is None
                    else query.created_at.astimezone(UTC)
                )
                stale_tick_note = (
                    " (ВНИМАНИЕ: последняя сделка MOEX устарела — торги сейчас закрыты или ликвидности нет, не описывай как живой импульс!)"
                    if (ref_q_utc - tick_utc).total_seconds() > 1200
                    else ""
                )
                m_lines.append(
                    f"Время последней котировки: {tick_utc.astimezone(_MSK).strftime('%d.%m.%Y %H:%M МСК')}{stale_tick_note}"
                )
            if market_context.last_price is not None:
                m_lines.append(f"Последняя цена сделки: {market_context.last_price:.2f}")
            if market_context.change_pct is not None:
                m_lines.append(
                    f"Изменение за сессию MOEX (от прошлого закрытия): {signed_float(market_context.change_pct, 2)}%"
                )
            if market_context.change_5m_pct is not None:
                m_lines.append(f"Импульс за 5 мин: {signed_float(market_context.change_5m_pct, 2)}%")
            if market_context.change_30m_pct is not None:
                m_lines.append(f"Импульс за 30 мин: {signed_float(market_context.change_30m_pct, 2)}%")
            if market_context.change_60m_pct is not None:
                m_lines.append(f"Импульс за 60 мин: {signed_float(market_context.change_60m_pct, 2)}%")
            if market_context.bid_price and market_context.ask_price:
                m_lines.append(f"Лучший Bid: {market_context.bid_price:.2f}, Ask: {market_context.ask_price:.2f}")
            if market_context.spread_bps is not None:
                m_lines.append(f"Спред: {market_context.spread_bps:.1f} б.п.")
            if market_context.vwap is not None:
                m_lines.append(f"Дневной VWAP: {market_context.vwap:.2f}")
            if market_context.pdh or market_context.pdl or market_context.prev_close:
                lvl_bits = []
                if market_context.pdh:
                    lvl_bits.append(f"PDH {market_context.pdh:.2f}")
                if market_context.pdl:
                    lvl_bits.append(f"PDL {market_context.pdl:.2f}")
                if market_context.prev_close:
                    lvl_bits.append(f"Закр. пред. {market_context.prev_close:.2f}")
                m_lines.append("Уровни пред. сессии: " + " · ".join(lvl_bits))
            if market_context.pivot_summary:
                m_lines.append(f"Уровни Пивот: {market_context.pivot_summary}")
            if market_context.positions_ratio_summary:
                m_lines.append(f"Позиции участников (MOEX + SHFE/CFTC):\n{market_context.positions_ratio_summary}")
            if market_context.global_venues_summary:
                m_lines.append(f"МИРОВЫЕ ПЛОЩАДКИ (OI / ΔOI / ПОТОК ПО ТЕКУЩЕМУ ЦЕНТРУ):\n{market_context.global_venues_summary}")
            if market_context.recent_signals_summary:
                m_lines.append(
                    "Последние алерты системы (исторические события — НЕ объявляй их актуальными, "
                    "если текущая цена/Δ5м/Δ30м противоречит):"
                )
                m_lines.extend(f"  • {s}" for s in market_context.recent_signals_summary)
            market_section = "\n".join(m_lines)

        # Assemble internet news section
        news_section = "Свежие новости из сети не найдены."
        if news_items:
            n_lines = []
            for item in news_items[:6]:
                src = f" ({item.source})" if item.source else ""
                date_tag = f" [дата: {item.published_at}]" if item.published_at else ""
                n_lines.append(f"• {item.title}{src}{date_tag}")
                if item.summary:
                    n_lines.append(f"  Кратко: {item.summary[:160]}")
            news_section = "\n".join(n_lines)

        web_factcheck_note = self._run_live_web_factcheck(query, now_utc=query.created_at)
        web_factcheck_block = (
            f"ПРОВЕРКА В ИНТЕРНЕТЕ (GOOGLE SEARCH, АКТУАЛЬНО НА СЕГОДНЯ):\n{web_factcheck_note}\n\n"
            if web_factcheck_note
            else ""
        )

        # Assemble conversation history if available
        history_section = ""
        if query.dialogue_history:
            h_lines = ["ИСТОРИЯ ДИАЛОГА (ПРЕДЫДУЩИЕ СООБЩЕНИЯ В ТРЕДЕ):"]
            for idx, msg in enumerate(query.dialogue_history, start=1):
                role_label = "Деск" if msg.role in {"trader", "bot"} else f"Пользователь ({msg.user_name or 'Трейдер'})"
                h_lines.append(f'{idx}. {role_label}: "{msg.text}"')
            history_section = "\n".join(h_lines) + "\n\n"

        command_docs_block = (
            f"ДОКУМЕНТАЦИЯ КОМАНД И СЛОВАРЯ БОТА:\n{query.command_docs_context}\n\n"
            if query.command_docs_context
            else ""
        )
        signal_catalog_block = (
            f"АКТИВНЫЙ КАТАЛОГ ОТСЛЕЖИВАЕМЫХ СИГНАЛОВ И ПРАВИЛА ИНТЕРПРЕТАЦИИ:\n{query.signal_catalog_context}\n\n"
            if query.signal_catalog_context
            else ""
        )
        reply_block_text = query.reply_rich_context or query.reply_to_text
        freshness_note = (query.reply_card_freshness_note or "").strip()
        is_stale_reply_card = ("УСТАРЕЛА" in freshness_note) or ("ЗАВЕРШЕНА" in freshness_note)
        freshness_prefix = f"{freshness_note}\n" if freshness_note else ""
        if reply_block_text and is_stale_reply_card:
            reply_block = (
                f"{freshness_prefix}"
                f'КОНТЕКСТ КАРТОЧКИ / СООБЩЕНИЯ, НА КОТОРОЕ ОТВЕЧАЕТ ПОЛЬЗОВАТЕЛЬ:\n"{reply_block_text}"\n'
                "ВАЖНО: Исходная карточка УСТАРЕЛА/ЗАВЕРШЕНА. НЕ повторяй её старый импульс, стопы "
                "или «раскорреляцию» как текущую реальность — опирайся на АКТУАЛЬНЫЕ текущие данные ниже!\n\n"
            )
        elif reply_block_text and intent_kind == CopilotIntentKind.FOLLOWUP_ON_MESSAGE.value:
            reply_block = (
                f"{freshness_prefix}"
                f'КОНТЕКСТ КАРТОЧКИ / СООБЩЕНИЯ, НА КОТОРОЕ ОТВЕЧАЕТ ПОЛЬЗОВАТЕЛЬ:\n"{reply_block_text}"\n'
                "ВАЖНО: Пользователь продолжает разговор/уточняет данные именно по указанной выше карточке "
                "или сообщению. Продолжи расчёт или поясни ответ строго в этом контексте, "
                "не переключаясь на посторонние темы или тикеры.\n\n"
            )
        elif reply_block_text:
            reply_block = (
                f"{freshness_prefix}"
                f'КОНТЕКСТ КАРТОЧКИ / СООБЩЕНИЯ, НА КОТОРОЕ ОТВЕЧАЕТ ПОЛЬЗОВАТЕЛЬ:\n"{reply_block_text}"\n\n'
            )
        else:
            reply_block = ""
        overview_block = (
            f"ОБЗОР РЫНКА MOEX:\n{query.market_overview_summary}\n\n"
            if query.market_overview_summary
            else ""
        )
        speaker_label = f" ({query.user_name})" if query.user_name else ""

        if needs_exchange_clock or allow_setup or query.market_overview_summary or (query.desk_context and intent_kind == CopilotIntentKind.PORTFOLIO_QUESTION.value) or reply_block_text:
            prompt_parts: list[str] = []
            if needs_exchange_clock:
                session_section = _build_moex_time_and_session_section(query.created_at)
                prompt_parts.append(f"ВРЕМЯ И СТАТУС БИРЖИ (MOEX):\n{session_section}\n\n")
            if query.desk_context and intent_kind == CopilotIntentKind.PORTFOLIO_QUESTION.value:
                prompt_parts.append(f"КОНТЕКСТ ПОРТФЕЛЯ И РЕЖИМА:\n{query.desk_context}\n\n")
            if overview_block:
                prompt_parts.append(overview_block)
            if command_docs_block:
                prompt_parts.append(command_docs_block)
            if signal_catalog_block:
                prompt_parts.append(signal_catalog_block)
            if history_section:
                prompt_parts.append(history_section)
            prompt_parts.append(f'ВОПРОС ПОЛЬЗОВАТЕЛЯ{speaker_label}: "{query.query_text}"\n\n')
            if reply_block:
                prompt_parts.append(reply_block)
            if is_single_ticker_intent and market_context is not None:
                prompt_parts.append(f"ТЕКУЩАЯ МИКРОСТРУКТУРА И УРОВНИ РЫНКА:\n{market_section}\n\n")
            if web_factcheck_block:
                prompt_parts.append(web_factcheck_block)
            if news_items:
                prompt_parts.append(f"АКТУАЛЬНЫЙ ИНТЕРНЕТ-НОВОСТНОЙ ФОН:\n{news_section}\n\n")
            if allow_setup:
                prompt_parts.append(
                    "СФОРМИРУЙ ОТВЕТ СТРОГО В ВИДЕ JSON:\n"
                    "{\n"
                    '  "direct_answer": "Прямой, естественный, емкий ответ на конкретный вопрос пользователя (1-3 абзаца)",\n'
                    '  "market_stance": "BULLISH" | "BEARISH" | "NEUTRAL" | "CAUTIOUS" | "ARBITRAGE",\n'
                    '  "thesis_title": "Краткая суть (до 7 слов)",\n'
                    '  "microstructure_analysis": "Краткий контекст стакана / VWAP / уровней (или пустая строка)",\n'
                    '  "news_drivers_analysis": "Краткий контекст свежих драйверов (или пустая строка)",\n'
                    '  "key_levels": ["Поддержка: ...", "Сопротивление: ..."] или [],\n'
                    '  "actionable_setup": "Конкретный сетап с точкой входа, SL и TP (или пустая строка)",\n'
                    '  "risk_factors": ["Риск 1"] или [],\n'
                    '  "news_catalysts": ["Заголовок свежей новости"] или []\n'
                    "}"
                )
            else:
                prompt_parts.append(
                    f"РЕЖИМ ОТВЕТА: {intent_kind.upper()} (БЕЗ ВЫДУМАННОГО ТОРГОВОГО СЕТАПА).\n"
                    'Ответь строго по существу вопроса в "direct_answer". '
                    'Не выдумывай посторонние тикеры, торговые сетапы или уровни: верни '
                    '"actionable_setup": "", "key_levels": [], "risk_factors": [].\n\n'
                    "СФОРМИРУЙ ОТВЕТ СТРОГО В ВИДЕ JSON:\n"
                    "{\n"
                    '  "direct_answer": "Точный, естественный и емкий ответ на вопрос (1-3 абзаца)",\n'
                    '  "market_stance": "NEUTRAL",\n'
                    '  "thesis_title": "Краткая суть (до 7 слов)",\n'
                    '  "microstructure_analysis": "",\n'
                    '  "news_drivers_analysis": "",\n'
                    '  "key_levels": [],\n'
                    '  "actionable_setup": "",\n'
                    '  "risk_factors": [],\n'
                    '  "news_catalysts": []\n'
                    "}"
                )
            user_prompt = "".join(prompt_parts)
        else:
            mode_label = (
                "СПРАВКА ПО КОМАНДАМ БОТА"
                if intent_kind == CopilotIntentKind.BOT_COMMAND_HELP.value
                else "ОБЩИЙ / ТЕОРЕТИЧЕСКИЙ ВОПРОС"
            )
            user_prompt = (
                f"{command_docs_block}"
                f"{signal_catalog_block}"
                f"{history_section}"
                f'ВОПРОС ПОЛЬЗОВАТЕЛЯ{speaker_label}: "{query.query_text}"\n\n'
                f"{web_factcheck_block}"
                f"РЕЖИМ ОТВЕТА: {mode_label} (БЕЗ ПРИВЯЗКИ К ТИКЕРУ).\n"
                'Ответь строго по существу вопроса в "direct_answer". '
                "Если в блоке ДОКУМЕНТАЦИЯ КОМАНД И СЛОВАРЯ БОТА есть подходящая команда, естественно упомяни её (например /kelly, /tax, /bond). "
                "Запрещено упоминать посторонние тикеры (SBER и др.), текущую сессию или выдумывать "
                'сетап/уровни/риски/новости: верни "actionable_setup": "", "key_levels": [], '
                '"risk_factors": [], "news_catalysts": [].\n\n'
                "СФОРМИРУЙ ОТВЕТ СТРОГО В ВИДЕ JSON:\n"
                "{\n"
                '  "direct_answer": "Точный, емкий ответ на вопрос (1-3 абзаца)",\n'
                '  "market_stance": "NEUTRAL",\n'
                '  "thesis_title": "Краткая суть (до 7 слов)",\n'
                '  "microstructure_analysis": "",\n'
                '  "news_drivers_analysis": "",\n'
                '  "key_levels": [],\n'
                '  "actionable_setup": "",\n'
                '  "risk_factors": [],\n'
                '  "news_catalysts": []\n'
                "}"
            )

        data = {
            "systemInstruction": {"parts": [{"text": system_instruction}]},
            "contents": [{"parts": [{"text": user_prompt}]}],
            "generationConfig": {
                "responseMimeType": "application/json",
                "temperature": 0.2,
                "maxOutputTokens": 4096,
                "responseSchema": {
                    "type": "OBJECT",
                    "properties": {
                        "direct_answer": {"type": "STRING"},
                        "market_stance": {
                            "type": "STRING",
                            "enum": ["BULLISH", "BEARISH", "NEUTRAL", "CAUTIOUS", "ARBITRAGE"],
                        },
                        "thesis_title": {"type": "STRING"},
                        "microstructure_analysis": {"type": "STRING"},
                        "news_drivers_analysis": {"type": "STRING"},
                        "key_levels": {"type": "ARRAY", "items": {"type": "STRING"}},
                        "actionable_setup": {"type": "STRING"},
                        "risk_factors": {"type": "ARRAY", "items": {"type": "STRING"}},
                        "news_catalysts": {"type": "ARRAY", "items": {"type": "STRING"}},
                    },
                    "required": [
                        "direct_answer",
                        "market_stance",
                        "thesis_title",
                    ],
                },
            },
        }

        tokens = 0
        last_model = self._models[0]
        for candidate_model in self._models:
            last_model = candidate_model
            url = f"{GEMINI_API_BASE}/models/{candidate_model}:generateContent"
            curr_payload = dict(data)
            curr_gen = dict(data["generationConfig"])
            if "pro" in candidate_model.lower():
                curr_gen["thinkingConfig"] = {"thinkingBudget": 256}
            curr_payload["generationConfig"] = curr_gen
            for attempt in range(2):
                try:
                    resp = self._client.post(url, json=curr_payload, headers={"x-goog-api-key": self._api_key})
                    if resp.status_code == 400 and "thinkingConfig" in curr_payload["generationConfig"]:
                        retry_payload = dict(curr_payload)
                        retry_gen = dict(curr_payload["generationConfig"])
                        retry_gen.pop("thinkingConfig", None)
                        retry_payload["generationConfig"] = retry_gen
                        resp = self._client.post(url, json=retry_payload, headers={"x-goog-api-key": self._api_key})
                    if resp.status_code == 200:
                        body = resp.json()
                        usage = body.get("usageMetadata") or {}
                        tokens = int(usage.get("totalTokenCount") or 0)
                        candidates = body.get("candidates") or []
                        if candidates:
                            parts = candidates[0].get("content", {}).get("parts", [])
                            non_thought_text = "".join(
                                str(p.get("text") or "")
                                for p in parts
                                if isinstance(p, dict) and not p.get("thought")
                            ).strip()
                            if not non_thought_text:
                                non_thought_text = "".join(
                                    str(p.get("text") or "")
                                    for p in parts
                                    if isinstance(p, dict)
                                ).strip()
                            if non_thought_text:
                                parsed = _extract_json(non_thought_text)
                                safe_ticker = (
                                    (query.ticker or (market_context.ticker if market_context else None))
                                    if is_single_ticker_intent
                                    else None
                                )
                                return TraderCopilotResponse(
                                    ticker=safe_ticker,
                                    market_stance=str(parsed.get("market_stance") or "NEUTRAL").upper(),
                                    thesis_title=str(parsed.get("thesis_title") or "Консультация торгового деска"),
                                    microstructure_analysis=(
                                        str(parsed.get("microstructure_analysis") or "")
                                        if allow_setup
                                        else ""
                                    ),
                                    news_drivers_analysis=(
                                        str(parsed.get("news_drivers_analysis") or "")
                                        if allow_setup
                                        else ""
                                    ),
                                    key_levels=(
                                        tuple(str(k) for k in parsed.get("key_levels", []))
                                        if allow_setup
                                        else ()
                                    ),
                                    actionable_setup=(
                                        str(parsed.get("actionable_setup") or "")
                                        if allow_setup
                                        else ""
                                    ),
                                    risk_factors=(
                                        tuple(str(r) for r in parsed.get("risk_factors", []))
                                        if allow_setup
                                        else ()
                                    ),
                                    news_catalysts=(
                                        tuple(str(c) for c in parsed.get("news_catalysts", []))
                                        if (allow_setup and news_items)
                                        else ()
                                    ),
                                    direct_answer=str(parsed.get("direct_answer") or ""),
                                    model_used=candidate_model,
                                    tokens_used=tokens,
                                    news_items=tuple(news_items[:6]) if (allow_setup and news_items) else (),
                                )
                    elif resp.status_code == 503:
                        logger.warning("Gemini model %s busy (503), attempt %d/2", candidate_model, attempt + 1)
                        if attempt == 0:
                            time.sleep(1.2)
                            continue
                    elif resp.status_code == 429:
                        logger.warning("Gemini model %s quota exceeded (429), trying fallback model...", candidate_model)
                        break
                    else:
                        logger.warning("Gemini Trader request to %s failed: %s %s", candidate_model, resp.status_code, resp.text[:200])
                        break
                except Exception:
                    logger.exception("Error communicating with Gemini Trader model %s", candidate_model)
                    break

        # Fallback response if all models failed
        return TraderCopilotResponse(
            ticker=query.ticker,
            market_stance="CAUTIOUS",
            thesis_title="Деск формирует оценку",
            microstructure_analysis=(
                f"Данные по инструменту: последняя цена {market_context.last_price:.2f} ₽."
                if (market_context and market_context.last_price is not None)
                else "Данные стакана и ленты временно недоступны."
            ),
            news_drivers_analysis="Высокая нагрузка на аналитический шлюз котировок. Повторите запрос через несколько секунд.",
            key_levels=(),
            actionable_setup="Воздержаться от сделок до обновления аналитической сводки.",
            risk_factors=("Временная задержка ответа аналитического шлюза",),
            news_catalysts=(),
            direct_answer="Высокая нагрузка на аналитический шлюз котировок. Пожалуйста, повторите запрос через несколько секунд.",
            model_used=last_model,
            tokens_used=tokens,
        )
