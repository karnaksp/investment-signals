"""Domain entities and value objects for LLM-driven signal analysis."""

from __future__ import annotations

import html
import re
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from datetime import datetime


@dataclass(frozen=True)
class NewsArticle:
    """A news item related to an instrument or sector."""

    title: str
    summary: str = ""
    published_at: str = ""
    source: str = ""
    url: str = ""
    ticker: str = ""
    sector: str = ""
    source_urls: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class RecentSignalSummary:
    """Brief summary of a recently emitted signal for temporal context tracking."""

    detected_at: datetime
    signal_type: str
    summary: str
    last_price: float | None = None
    price_change_bps: float | None = None
    signed_delta_qty: float | None = None


@dataclass(frozen=True)
class LlmSignalContext:
    """Normalized context supplied to the LLM for signal analysis."""

    ticker: str
    signal_type: str
    instrument_name: str = ""
    asset_class: str = ""
    notional_rub: float | None = None
    lots: float | None = None
    last_price: float | None = None
    spread_bps: float | None = None
    price_change_pct: float | None = None
    volume_ratio: float | None = None
    orderbook_imbalance: float | None = None
    trade_direction: str = ""
    headline_ru: str = ""
    news_items: tuple[NewsArticle, ...] = ()
    market_regime: str = ""
    signed_delta_lots: float | None = None
    delta_ratio_pct: float | None = None
    underlying_benchmark: str = ""
    recent_signals_history: tuple[str, ...] = ()
    session_price_context: str = ""
    open_interest_delta: float | None = None
    positioning_context: str = ""
    crowd_context: str = ""


@dataclass(frozen=True)
class LlmAnalysisResult:
    """Structured output returned from the LLM signal analysis."""

    has_catalyst: bool
    catalyst_summary: str
    reaction_type: str
    trade_bias: str
    suggested_action: str
    risk_factor: str
    invalidation_level: str = ""
    market_context_summary: str = ""
    confidence_score: float = 0.0
    model_used: str = ""
    tokens_used: int = 0
    orderflow_interpretation: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "has_catalyst": self.has_catalyst,
            "catalyst_summary": self.catalyst_summary,
            "reaction_type": self.reaction_type,
            "trade_bias": self.trade_bias,
            "suggested_action": self.suggested_action,
            "risk_factor": self.risk_factor,
            "invalidation_level": self.invalidation_level,
            "market_context_summary": self.market_context_summary,
            "confidence_score": self.confidence_score,
            "model_used": self.model_used,
            "tokens_used": self.tokens_used,
            "orderflow_interpretation": self.orderflow_interpretation,
        }


_BIAS_RU_MAP: dict[str, str] = {
    "LONG": "ЛОНГ",
    "SHORT": "ШОРТ",
    "NEUTRAL": "НЕЙТРАЛЬНО",
    "RANGE": "БОКОВИК",
}

_ACTION_RU_MAP: dict[str, str] = {
    "WATCH_CONFIRMATION": "",
    "WAIT_CONFIRMATION": "",
    "WAIT": "",
    "BUY_MOMENTUM": "по импульсу",
    "SELL_MOMENTUM": "по импульсу",
    "LONG_MOMENTUM": "по импульсу",
    "SHORT_MOMENTUM": "по импульсу",
    "BREAKOUT_FOLLOW": "по пробою",
    "WAIT_PULLBACK": "ждать откат",
    "PULLBACK_ENTRY": "на откате",
    "SCALP_REVERSAL": "контртренд",
    "HOLD": "удержание",
    "ENTER_LONG": "по импульсу",
    "ENTER_SHORT": "по импульсу",
    "FOLLOW_TREND": "по импульсу",
    "FADE": "контртренд",
    "FADE_MOVE": "контртренд",
    "MEAN_REVERT": "контртренд",
    "COUNTER_TREND": "контртренд",
    "SKIP": "пропустить",
    "AVOID": "пропустить",
    "IGNORE": "пропустить",
    "NOISE_RISK": "пропустить",
    "TAKE_PROFIT": "фиксация",
    "REDUCE": "фиксация",
}

_FILLER_SUBSTRINGS = (
    "повышенная внутридневная волатильность; контролируйте стоп и проскальзывание",
    "по уровню отмены в карточке сигнала",
    "подтверждённых корпоративных новостей в ленте нет",
    "локальный дисбаланс рыночных заявок в стакане",
    "контур moex без критических флагов",
)

_PRESERVE_UPPER_PREFIXES = ("MOEX", "GLDRUB", "USDRUB", "CNYRUB", "IMOEX", "ЦБ", "РФ", "ФРС", "ОФЗ", "COMEX", "ICE")


def format_llm_verdict_ru(trade_bias: str, suggested_action: str = "") -> str:
    """Translate LLM bias and action codes into concise Russian card header verdict."""
    bias_key = (trade_bias or "").strip().upper()
    bias_ru = _BIAS_RU_MAP.get(bias_key, (trade_bias or "").strip())
    act_raw = (suggested_action or "").strip()
    act_ru = _ACTION_RU_MAP.get(act_raw.upper(), act_raw)
    if bias_ru and act_ru:
        return f"{bias_ru} · {act_ru}"
    return bias_ru or act_ru


_NO_EXTERNAL_NEWS_MARKERS = (
    "новостей нет",
    "новостных драйверов нет",
    "новостного драйвера нет",
    "новостного повода нет",
    "новостного фона нет",
    "без новостного",
    "без внешних новостей",
    "в отсутствие новостей",
    "внешних новостей нет",
    "внешнего новостного",
    "внешних инфоповодов нет",
    "не связан с новостями",
    "не связано с новостями",
    "новостей в ленте нет",
    "корпоративных новостей в ленте нет",
    "специфичных новостей",
    "специфических новостей",
    "прямых новостей нет",
    "триггеров не зафиксировано",
    "инфоповодов нет",
)


def _is_generic_filler(text: str) -> bool:
    norm = (text or "").strip().lower()
    if not norm:
        return True
    return norm in _FILLER_SUBSTRINGS or (
        len(norm) <= 95 and any(p in norm for p in _FILLER_SUBSTRINGS)
    )


def _is_no_external_news_statement(text: str) -> bool:
    norm = (text or "").strip().lower()
    return any(m in norm for m in _NO_EXTERNAL_NEWS_MARKERS)


def _compact_market_context_ru(raw: str) -> str:
    """Shorten deterministic regime badges while preserving full LLM prose sentences."""
    text = (raw or "").strip()
    if not text or _is_generic_filler(text):
        return ""
    if "·" not in text:
        if len(text) > 1 and text[0].islower():
            return text[0].upper() + text[1:]
        return text
    for sep in (" — ", " - "):
        if sep in text:
            text = text.split(sep, maxsplit=1)[0].strip()
    if not text or _is_generic_filler(text):
        return ""
    parts: list[str] = []
    for seg in text.split("·"):
        s = seg.strip()
        if not s:
            continue
        if len(s) > 1 and not s.startswith(_PRESERVE_UPPER_PREFIXES) and s[0].isupper() and s[1].islower():
            s = s[0].lower() + s[1:]
        parts.append(s)
    return " · ".join(parts)


def format_llm_analysis_html(
    result: LlmAnalysisResult,
    *,
    news_items: Sequence[NewsArticle] = (),
) -> str:
    """Format structured Variant 2 analysis bullets in Russian with bold labels and paragraph spacing."""
    lines: list[str] = []

    if result.orderflow_interpretation and result.orderflow_interpretation.strip():
        lines.append(f"• <b>Поток:</b> {html.escape(result.orderflow_interpretation.strip())}")

    compact_ctx = _compact_market_context_ru(result.market_context_summary)
    if compact_ctx:
        lines.append(f"• <b>Фон:</b> {html.escape(compact_ctx)}")

    driver_text = result.catalyst_summary.strip() if result.catalyst_summary else ""
    src_suffix = ""
    if news_items and (result.has_catalyst or not _is_no_external_news_statement(driver_text)):
        from tinvest_signal_engine.domain.news_intelligence import (
            format_news_article_sources_html,
        )

        unique_links: list[str] = []
        seen_labels: set[str] = set()
        for item in news_items:
            link_html = format_news_article_sources_html(item, max_sources=2)
            if not link_html or "<a href=" not in link_html:
                continue
            label_key = re.sub(r"<[^>]+>", "", link_html).strip().lower()
            if link_html in unique_links or (label_key and label_key in seen_labels):
                continue
            unique_links.append(link_html)
            if label_key:
                seen_labels.add(label_key)
            if len(unique_links) >= 2:
                break
        if unique_links:
            src_suffix = f" <i>({', '.join(unique_links)})</i>"

    if driver_text and not _is_generic_filler(driver_text):
        lines.append(f"• <b>Причины:</b> {html.escape(driver_text)}{src_suffix}")
    elif result.has_catalyst and src_suffix:
        lines.append(f"• <b>Причины:</b> Корпоративный новостной фон{src_suffix}")

    risk_text = result.risk_factor.strip() if result.risk_factor else ""
    if risk_text and not _is_generic_filler(risk_text):
        lines.append(f"• <b>Риск:</b> {html.escape(risk_text)}")

    inv_text = result.invalidation_level.strip() if result.invalidation_level else ""
    if inv_text and not _is_generic_filler(inv_text):
        lines.append(f"• <b>Отмена:</b> {html.escape(inv_text)}")

    return "\n\n".join(lines)


def format_llm_analysis_plain(result: LlmAnalysisResult) -> str:
    """Format structured Variant 2 analysis into plain text with paragraph spacing."""
    lines: list[str] = []
    if result.orderflow_interpretation and result.orderflow_interpretation.strip():
        lines.append(f"Поток: {result.orderflow_interpretation.strip()}")
    compact_ctx = _compact_market_context_ru(result.market_context_summary)
    if compact_ctx:
        lines.append(f"Фон: {compact_ctx}")
    driver_text = result.catalyst_summary.strip() if result.catalyst_summary else ""
    if driver_text and not _is_generic_filler(driver_text):
        lines.append(f"Причины: {driver_text}")
    risk_text = result.risk_factor.strip() if result.risk_factor else ""
    if risk_text and not _is_generic_filler(risk_text):
        lines.append(f"Риск: {risk_text}")
    inv_text = result.invalidation_level.strip() if result.invalidation_level else ""
    if inv_text and not _is_generic_filler(inv_text):
        lines.append(f"Отмена: {inv_text}")
    return "\n\n".join(lines)


@dataclass(frozen=True)
class SwingLlmContext:
    """Context passed to senior Gemini model for plain-Russian SWING signal enrichment."""

    ticker: str
    signal_type: str
    direction: str
    holding_window_ru: str = ""
    instrument_name: str = ""
    asset_class: str = ""
    entry_low: float = 0.0
    entry_high: float = 0.0
    entry_mid: float = 0.0
    tp1_price: float = 0.0
    tp2_price: float = 0.0
    stop_price: float = 0.0
    potential_pct: float = 0.0
    risk_reward: float = 0.0
    human_setup_hint_ru: str = ""
    raw_pattern_notes_ru: str = ""
    positioning_summary_ru: str = ""
    underlying_benchmark: str = ""
    news_items: tuple[NewsArticle, ...] = ()
    market_regime_summary_ru: str = ""
    global_quotes_summary_ru: str = ""
    upcoming_calendar_events_ru: tuple[str, ...] = ()
    web_macro_context_ru: str = ""


@dataclass(frozen=True)
class SwingLlmAnalysisResult:
    """Plain-Russian LLM explanation of a SWING setup, reasons, and key risk."""

    idea_summary_ru: str
    reasons_summary_ru: str = ""
    risk_summary_ru: str = ""
    has_catalyst: bool = False
    model_used: str = ""
    tokens_used: int = 0
    event_catalyst_supported: bool = False
    event_alignment: str = "none"  # "supports" | "none" | "contradicts"
    upcoming_events_impact_ru: str = ""
    reject_reason_ru: str = ""


@dataclass(frozen=True, slots=True)
class SwingEventGateDecision:
    """Verdict of the mandatory world-event & macro catalyst gate for SWING signals."""

    allow_delivery: bool
    reason_code: str
    reason_ru: str
    alignment: str


def evaluate_swing_event_catalyst_gate(
    enrichment: Mapping[str, object] | None,
    *,
    gate_enabled: bool = True,
    fail_closed: bool = True,
) -> SwingEventGateDecision:
    """Decide whether a medium-term SWING setup has sufficient world-event backing."""
    if not gate_enabled:
        return SwingEventGateDecision(
            allow_delivery=True,
            reason_code="event_gate_disabled",
            reason_ru="Событийный фильтр для SWING отключён.",
            alignment="disabled",
        )
    if not enrichment:
        if fail_closed:
            return SwingEventGateDecision(
                allow_delivery=False,
                reason_code="event_gate_unavailable",
                reason_ru="Не удалось проверить внешний новостной и событийный фон (fail-closed).",
                alignment="unavailable",
            )
        return SwingEventGateDecision(
            allow_delivery=True,
            reason_code="event_gate_unavailable_fail_open",
            reason_ru="Событийный фильтр недоступен; пропуск по fail-open.",
            alignment="unavailable",
        )
    alignment = str(enrichment.get("event_alignment") or "").strip().lower()
    supported = bool(enrichment.get("event_catalyst_supported"))
    reject_note = str(enrichment.get("reject_reason_ru") or "").strip()
    if alignment == "contradicts":
        return SwingEventGateDecision(
            allow_delivery=False,
            reason_code="event_contradicts_direction",
            reason_ru=reject_note or "Текущие или предстоящие события противоречат направлению сигнала.",
            alignment="contradicts",
        )
    if supported and alignment in {"", "supports"}:
        return SwingEventGateDecision(
            allow_delivery=True,
            reason_code="event_catalyst_confirmed",
            reason_ru="Сигнал подтверждён актуальной обстановкой или значимыми предстоящими событиями.",
            alignment="supports",
        )
    return SwingEventGateDecision(
        allow_delivery=False,
        reason_code="no_event_catalyst",
        reason_ru=reject_note or "Нет значимых текущих или предстоящих событий, объясняющих движение.",
        alignment=alignment or "none",
    )


def format_swing_reasons_html(
    result: SwingLlmAnalysisResult,
    *,
    news_items: Sequence[NewsArticle] = (),
) -> str:
    """Format SWING `Причины` line with upcoming events and clickable italic source links."""
    driver_text = (result.reasons_summary_ru or "").strip()
    upcoming_text = (result.upcoming_events_impact_ru or "").strip()
    src_suffix = ""
    if news_items and (
        result.has_catalyst
        or result.event_catalyst_supported
        or not _is_no_external_news_statement(driver_text)
    ):
        from tinvest_signal_engine.domain.news_intelligence import (
            format_news_article_sources_html,
        )

        unique_links: list[str] = []
        seen_labels: set[str] = set()
        for item in news_items:
            link_html = format_news_article_sources_html(item, max_sources=2)
            if not link_html or "<a href=" not in link_html:
                continue
            label_key = re.sub(r"<[^>]+>", "", link_html).strip().lower()
            if link_html in unique_links or (label_key and label_key in seen_labels):
                continue
            unique_links.append(link_html)
            if label_key:
                seen_labels.add(label_key)
            if len(unique_links) >= 2:
                break
        if unique_links:
            src_suffix = f" <i>({', '.join(unique_links)})</i>"
    upcoming_suffix = ""
    if upcoming_text and upcoming_text.lower() not in driver_text.lower():
        upcoming_suffix = f" Предстоящие события: {html.escape(upcoming_text)}"
    if driver_text and not _is_generic_filler(driver_text):
        return f"{html.escape(driver_text)}{upcoming_suffix}{src_suffix}"
    if upcoming_text:
        return f"Предстоящие события: {html.escape(upcoming_text)}{src_suffix}"
    if (result.has_catalyst or result.event_catalyst_supported) and src_suffix:
        return f"Подтверждено новостным фоном{src_suffix}"
    return ""


# ==============================================================================
# Helper mappings for human-readable instrument context (Domain pure functions)
# ==============================================================================

FUTURES_PREFIX_MAP: dict[str, tuple[str, str]] = {
    "EU": ("Фьючерс на курс EUR/RUB (евро к рублю)", "валютный фьючерс"),
    "SI": ("Фьючерс на курс USD/RUB (доллар к рублю)", "валютный фьючерс"),
    "CR": ("Фьючерс на курс CNY/RUB (юань к рублю)", "валютный фьючерс"),
    "ED": ("Фьючерс на валютную пару EUR/USD", "валютный фьючерс"),
    "RI": ("Фьючерс на долларовый индекс РТС", "индексный фьючерс"),
    "MX": ("Фьючерс на рублевый индекс Мосбиржи (IMOEX)", "индексный фьючерс"),
    "MM": ("Мини-фьючерс на индекс Мосбиржи", "индексный фьючерс"),
    "GD": ("Фьючерс на золото (XAU)", "сырьевой фьючерс"),
    "SV": ("Фьючерс на серебро (XAG)", "сырьевой фьючерс"),
    "BR": ("Фьючерс на нефть марки Brent", "сырьевой фьючерс"),
    "NG": ("Фьючерс на природный газ (Henry Hub)", "сырьевой фьючерс"),
    "PD": ("Фьючерс на палладий", "сырьевой фьючерс"),
    "PT": ("Фьючерс на платину", "сырьевой фьючерс"),
    "SR": ("Фьючерс на акции Сбербанка", "акционный фьючерс"),
    "GZ": ("Фьючерс на акции Газпрома", "акционный фьючерс"),
    "LK": ("Фьючерс на акции Лукойла", "акционный фьючерс"),
    "RN": ("Фьючерс на акции Роснефти", "акционный фьючерс"),
    "VB": ("Фьючерс на акции ВТБ", "акционный фьючерс"),
    "MN": ("Фьючерс на акции Магнита", "акционный фьючерс"),
    "AL": ("Фьючерс на акции Алроса", "акционный фьючерс"),
    "CH": ("Фьючерс на акции Северстали", "акционный фьючерс"),
    "NL": ("Фьючерс на акции НЛМК", "акционный фьючерс"),
    "PZ": ("Фьючерс на акции Полюса", "акционный фьючерс"),
    "AF": ("Фьючерс на акции Аэрофлота", "акционный фьючерс"),
    "SN": ("Фьючерс на акции Сургутнефтегаза", "акционный фьючерс"),
    "TT": ("Фьючерс на акции Т-Технологий (ТКС)", "акционный фьючерс"),
    "YD": ("Фьючерс на акции Яндекса", "акционный фьючерс"),
}

EQUITIES_MAP: dict[str, tuple[str, str]] = {
    "SBER": ("Акции Сбербанка", "акции РФ"),
    "SBERP": ("Привилегированные акции Сбербанка", "акции РФ"),
    "GAZP": ("Акции Газпрома", "акции РФ"),
    "LKOH": ("Акции Лукойла", "акции РФ"),
    "ROSN": ("Акции Роснефти", "акции РФ"),
    "NVTK": ("Акции Новатэка", "акции РФ"),
    "GMKN": ("Акции ГМК Норильский никель", "акции РФ"),
    "VTBR": ("Акции Банка ВТБ", "акции РФ"),
    "T": ("Акции Т-Технологий (ТКС Холдинг)", "акции РФ"),
    "YNDX": ("Акции Яндекса", "акции РФ"),
    "YDEX": ("Акции Яндекса", "акции РФ"),
    "MGNT": ("Акции Магнита", "акции РФ"),
    "PLZL": ("Акции Полюса (золотодобыча)", "акции РФ"),
    "ALRS": ("Акции Алроса (алмазы)", "акции РФ"),
    "CHMF": ("Акции Северстали", "акции РФ"),
    "NLMK": ("Акции НЛМК", "акции РФ"),
    "MAGN": ("Акции ММК", "акции РФ"),
    "MOEX": ("Акции Московской Биржи", "акции РФ"),
    "AFLT": ("Акции Аэрофлота", "акции РФ"),
    "SNGS": ("Акции Сургутнефтегаза", "акции РФ"),
    "SNGSP": ("Привилегированные акции Сургутнефтегаза", "акции РФ"),
    "TATN": ("Акции Татнефти", "акции РФ"),
    "TATNP": ("Привилегированные акции Татнефти", "акции РФ"),
    "MTSS": ("Акции МТС", "акции РФ"),
    "OZON": ("Акции Ozon", "акции РФ"),
    "VKCO": ("Акции VK", "акции РФ"),
    "AFKS": ("Акции АФК Система", "акции РФ"),
    "FEES": ("Акции ФСК-Россети", "акции РФ"),
    "IRAO": ("Акции Интер РАО", "акции РФ"),
    "HYDR": ("Акции РусГидро", "акции РФ"),
    "RUAL": ("Акции РУСАЛ", "акции РФ"),
    "TRNFP": ("Привилегированные акции Транснефти", "акции РФ"),
    "POSI": ("Акции Positive Technologies", "акции РФ"),
    "ASTR": ("Акции Группы Астра", "акции РФ"),
    "SOFL": ("Акции Софтлайн", "акции РФ"),
    "CBOM": ("Акции МКБ", "акции РФ"),
    "BSPB": ("Акции Банка Санкт-Петербург", "акции РФ"),
    "SELG": ("Акции Селигдар", "акции РФ"),
    "UGLD": ("Акции ЮГК", "акции РФ"),
}


NEO_PERP_MAP: dict[str, tuple[str, str]] = {
    "BTCUSDPERPA": ("Neo Bitcoin (бессрочный)", "крипто-неоактив"),
    "ETHUSDPERPA": ("Neo Ethereum (бессрочный)", "крипто-неоактив"),
    "SOLUSDPERPA": ("Neo Solana (бессрочный)", "крипто-неоактив"),
    "XRPUSDPERPA": ("Neo Ripple (бессрочный)", "крипто-неоактив"),
    "TRXUSDPERPA": ("Neo Tron (бессрочный)", "крипто-неоактив"),
    "NVDAPERPA": ("Neo NVIDIA (бессрочный)", "неоактив США"),
    "TSLAPERPA": ("Neo Tesla (бессрочный)", "неоактив США"),
    "AMDPERPA": ("Neo AMD (бессрочный)", "неоактив США"),
    "AAPLPERPA": ("Neo Apple (бессрочный)", "неоактив США"),
    "AMZNPERPA": ("Neo Amazon (бессрочный)", "неоактив США"),
    "GOOGLPERPA": ("Neo Alphabet (бессрочный)", "неоактив США"),
    "MSTRPERPA": ("Neo Strategy (бессрочный)", "неоактив США"),
    "COINPERPA": ("Neo Coinbase (бессрочный)", "неоактив США"),
    "INTCPERPA": ("Neo Intel (бессрочный)", "неоактив США"),
    "MUPERPA": ("Neo Micron (бессрочный)", "неоактив США"),
    "NBISPERPA": ("Neo Nebius (бессрочный)", "неоактив США"),
    "HOODPERPA": ("Neo Robinhood (бессрочный)", "неоактив США"),
    "NFLXPERPA": ("Neo Netflix (бессрочный)", "неоактив США"),
    "ANTPERPA": ("Neo Anthropic (бессрочный)", "неоактив США"),
}

MOEX_PERP_MAP: dict[str, tuple[str, str]] = {
    "BTCUSDF": ("Вечный фьючерс на индекс Bitcoin (MOEX)", "крипто-дериватив"),
    "ETHUSDF": ("Вечный фьючерс на индекс Ethereum (MOEX)", "крипто-дериватив"),
    "SOLUSDF": ("Вечный фьючерс на индекс Solana (MOEX)", "крипто-дериватив"),
    "XRPUSDF": ("Вечный фьючерс на индекс Ripple (MOEX)", "крипто-дериватив"),
    "TRXUSDF": ("Вечный фьючерс на индекс Tron (MOEX)", "крипто-дериватив"),
    "SP500F": ("Вечный фьючерс на SPY ETF / S&P 500 (MOEX)", "дериватив США"),
    "QQQF": ("Вечный фьючерс на QQQ ETF / Nasdaq 100 (MOEX)", "дериватив США"),
}


def resolve_instrument_info(ticker: str, class_code: str = "") -> tuple[str, str]:
    """Return (human_readable_name, asset_class) for a ticker."""
    raw_t = (ticker or "").upper().strip()
    cc = (class_code or "").upper().strip()
    if not raw_t:
        return "Неизвестный инструмент", "актив"

    if raw_t in NEO_PERP_MAP:
        return NEO_PERP_MAP[raw_t]
    if cc == "SPBDMFUT" or raw_t.endswith("PERPA"):
        base = raw_t.removesuffix("PERPA") or raw_t
        return f"Neo {base}", "неоактив"
    if raw_t in MOEX_PERP_MAP:
        return MOEX_PERP_MAP[raw_t]

    if raw_t in EQUITIES_MAP:
        return EQUITIES_MAP[raw_t]

    prefix2 = raw_t[:2]
    if cc == "SPBFUT" or (len(raw_t) >= 4 and prefix2 in FUTURES_PREFIX_MAP):
        if prefix2 in FUTURES_PREFIX_MAP:
            return FUTURES_PREFIX_MAP[prefix2]
        return f"Фьючерс {raw_t}", "дериватив"

    if cc == "SPBFUT":
        return f"Фьючерс {raw_t}", "дериватив"
    return f"Акции {raw_t}", "акции РФ"


FUTURES_BENCHMARK_NOTES: dict[str, str] = {
    "NG": "Фьючерс отслеживает американский Henry Hub (NYMEX/США, хаб Louisiana). НЕ европейский хаб TTF, НЕ трубопроводный газ РФ. Зависит от запасов в ПХГ США (EIA), погоды в США и работы экспортных СПГ-терминалов.",
    "BR": "Фьючерс отслеживает международный сорт Brent (ICE). Не путать с котировками и дисконтом смеси Urals.",
    "GD": "Фьючерс отслеживает спотовое золото XAU/USD (COMEX/LBMA).",
    "SV": "Фьючерс отслеживает спотовое серебро XAG/USD (COMEX).",
    "SI": "Фьючерс на курс USD/RUB на Мосбирже.",
    "CR": "Фьючерс на курс CNY/RUB на Мосбирже.",
    "ED": "Фьючерс на курс EUR/USD на Мосбирже.",
    "EU": "Фьючерс на курс EUR/RUB на Мосбирже.",
    "RI": "Долларовый индекс РТС (чувствителен к рублю и индексу IMOEX).",
    "MX": "Рублевый индекс Мосбиржи (IMOEX).",
    "MM": "Мини-фьючерс на индекс Мосбиржи.",
}


def resolve_benchmark_note(ticker: str) -> str:
    """Return specific commodity or derivative benchmark clarification if applicable."""
    raw_t = (ticker or "").upper().strip()
    if not raw_t:
        return ""
    prefix2 = raw_t[:2]
    return FUTURES_BENCHMARK_NOTES.get(prefix2, "")


@dataclass(frozen=True)
class AssetPositionLlmContext:
    """Context extracted from daily long/short position reports for LLM interpretation."""

    commodity: str
    commodity_name: str
    source_exchange: str
    trading_day: str
    previous_day: str
    sections_summary: str
    recent_news: tuple[NewsArticle, ...] = ()


@dataclass(frozen=True)
class AssetPositionAnalysisResult:
    """LLM analysis and macro interpretation of long/short positioning."""

    commodity: str
    sentiment: str  # BULLISH, BEARISH, NEUTRAL, OVERHEATED_BULLISH, OVERHEATED_BEARISH, SQUEEZE_RISK
    bias_title: str
    smart_money_summary: str
    crowd_bias: str
    interpretation: str
    macro_drivers: str
    actionable_advice: str
    risk_factors: str = ""
    model_used: str = ""
    tokens_used: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "commodity": self.commodity,
            "sentiment": self.sentiment,
            "bias_title": self.bias_title,
            "smart_money_summary": self.smart_money_summary,
            "crowd_bias": self.crowd_bias,
            "interpretation": self.interpretation,
            "macro_drivers": self.macro_drivers,
            "actionable_advice": self.actionable_advice,
            "risk_factors": self.risk_factors,
            "model_used": self.model_used,
            "tokens_used": self.tokens_used,
        }


def format_position_analysis_html(
    result: AssetPositionAnalysisResult, commodity_title: str = ""
) -> str:
    """Format position analysis into a clean Telegram HTML card without emojis or LLM tags."""
    sentiment_badges = {
        "BULLISH": "<b>БЫЧИЙ</b>",
        "BEARISH": "<b>МЕДВЕЖИЙ</b>",
        "NEUTRAL": "<b>НЕЙТРАЛЬНЫЙ</b>",
        "OVERHEATED_BULLISH": "<b>ПЕРЕГРЕТЫЙ ЛОНГ</b>",
        "OVERHEATED_BEARISH": "<b>ПЕРЕГРЕТЫЙ ШОРТ</b>",
        "SQUEEZE_RISK": "<b>РИСК СКВИЗА</b>",
    }
    badge = sentiment_badges.get(
        result.sentiment.upper(), f"<b>{html.escape(result.sentiment)}</b>"
    )
    title = html.escape(commodity_title or result.commodity.upper())

    lines = [
        f"<b>Анализ позиционирования · {title}</b> ({badge})",
    ]
    if result.bias_title:
        lines.append(f"<b>{html.escape(result.bias_title)}</b>\n")

    if result.smart_money_summary:
        lines.append(f"• <b>Умный капитал:</b> {html.escape(result.smart_money_summary)}")

    if result.crowd_bias:
        lines.append(f"• <b>Толпа / розница:</b> {html.escape(result.crowd_bias)}")

    if result.interpretation:
        lines.append(f"• <b>Что значит перевес:</b> {html.escape(result.interpretation)}")

    if result.macro_drivers:
        lines.append(f"• <b>Макро / динамика:</b> {html.escape(result.macro_drivers)}")

    if result.actionable_advice:
        lines.append(f"• <b>Рекомендация:</b> {html.escape(result.actionable_advice)}")

    if result.risk_factors:
        lines.append(f"• <b>Главный риск:</b> {html.escape(result.risk_factors)}")

    return "\n".join(lines)


def format_position_analysis_plain(
    result: AssetPositionAnalysisResult, commodity_title: str = ""
) -> str:
    """Plain-text fallback for position report analysis."""
    title = commodity_title or result.commodity.upper()
    lines = [
        f"[Анализ позиций: {title} - {result.sentiment}]",
        result.bias_title,
        f"Умный капитал: {result.smart_money_summary}",
        f"Интерпретация: {result.interpretation}",
        f"Рекомендация: {result.actionable_advice}",
    ]
    return "\n".join(lines)


# ==============================================================================
# 1. Pre-Market Briefing Models (Премаркет-брифинг и утренний контекст сессии)
# ==============================================================================

@dataclass(frozen=True)
class PreMarketBriefingContext:
    """Market context collected prior to market opening."""

    trading_date: str
    brent_price: float | None = None
    brent_change_pct: float | None = None
    gold_price: float | None = None
    gold_change_pct: float | None = None
    asia_sentiment: str = ""
    us_futures_sentiment: str = ""
    overnight_news: tuple[NewsArticle, ...] = ()
    corporate_events: tuple[str, ...] = ()
    macro_events: tuple[str, ...] = ()


@dataclass(frozen=True)
class PreMarketBriefingResult:
    """Synthesized pre-market intelligence."""

    trading_date: str
    overall_sentiment: str  # ПОЗИТИВНЫЙ, НЕГАТИВНЫЙ, НЕЙТРАЛЬНЫЙ, СМЕШАННЫЙ
    sentiment_headline: str
    key_drivers: tuple[str, ...]
    focus_sectors: tuple[str, ...]
    risk_factors: tuple[str, ...]
    actionable_summary: str
    model_used: str = ""
    tokens_used: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "trading_date": self.trading_date,
            "overall_sentiment": self.overall_sentiment,
            "sentiment_headline": self.sentiment_headline,
            "key_drivers": list(self.key_drivers),
            "focus_sectors": list(self.focus_sectors),
            "risk_factors": list(self.risk_factors),
            "actionable_summary": self.actionable_summary,
            "model_used": self.model_used,
            "tokens_used": self.tokens_used,
        }


def format_premarket_briefing_html(result: PreMarketBriefingResult) -> str:
    """Format morning pre-market briefing into clean Telegram HTML without emojis."""
    lines = [
        f"<b>Утренний обзор сессии · {html.escape(result.trading_date)}</b>",
        f"<b>Фон:</b> <b>{html.escape(result.overall_sentiment)}</b> — {html.escape(result.sentiment_headline)}\n",
    ]

    if result.key_drivers:
        lines.append("<b>Ключевые драйверы:</b>")
        lines.extend(f"• {html.escape(d)}" for d in result.key_drivers)
        lines.append("")

    if result.focus_sectors:
        lines.append("<b>Сектора в фокусе:</b>")
        lines.extend(f"• {html.escape(s)}" for s in result.focus_sectors)
        lines.append("")

    if result.risk_factors:
        lines.append("<b>Факторы риска:</b>")
        lines.extend(f"• {html.escape(r)}" for r in result.risk_factors)
        lines.append("")

    if result.actionable_summary:
        lines.append(f"<b>Резюме для открытия:</b> <i>{html.escape(result.actionable_summary)}</i>")

    return "\n".join(lines).strip()


# ==============================================================================
# 2. Morning Retracement Guard Models (Фильтр утренних гэпов)
# ==============================================================================

@dataclass(frozen=True)
class RetracementGuardContext:
    """Context for checking whether a morning opening gap is fundamental shock vs technical."""

    ticker: str
    gap_direction: str  # up, down
    gap_pct: float
    model_probability: float
    entry_reference_price: float = 0.0
    target_price: float = 0.0
    news_items: tuple[NewsArticle, ...] = ()
    corporate_events: tuple[str, ...] = ()


@dataclass(frozen=True)
class RetracementGuardDecision:
    """LLM decision whether to confirm, warn, or block an opening retracement trade."""

    ticker: str
    verdict: str  # CONFIRMED, WARNING, BLOCKED
    is_fundamental_shock: bool
    shock_reason: str
    recommendation: str
    confidence_score: float = 0.0
    model_used: str = ""
    tokens_used: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "ticker": self.ticker,
            "verdict": self.verdict,
            "is_fundamental_shock": self.is_fundamental_shock,
            "shock_reason": self.shock_reason,
            "recommendation": self.recommendation,
            "confidence_score": self.confidence_score,
            "model_used": self.model_used,
            "tokens_used": self.tokens_used,
        }


def format_retracement_guard_html(decision: RetracementGuardDecision) -> str:
    """Format Retracement Guard advisory note for Telegram without emojis or LLM tags."""
    if decision.verdict == "BLOCKED" or decision.is_fundamental_shock:
        return (
            f"<b>Контроль утреннего отката: БЛОКИРОВАНО</b> — Гэп вызван фундаментальным шоком: "
            f"{html.escape(decision.shock_reason)}. "
            f"<i>{html.escape(decision.recommendation)}</i>"
        )
    if decision.verdict == "WARNING":
        return (
            f"<b>Контроль утреннего отката: ВНИМАНИЕ</b> — Гэп имеет фундаментальный фон ({html.escape(decision.shock_reason)}). "
            f"Повышенный риск безоткатного движения! <i>{html.escape(decision.recommendation)}</i>"
        )
    return (
        f"<b>Контроль утреннего отката: ПОДТВЕРЖДЕНО</b> — Фундаментальных шоков не обнаружено, гэп технический. "
        f"<i>{html.escape(decision.recommendation or 'Статистическая вероятность возврата валидна.')}</i>"
    )


# ==============================================================================
# 3. Automated Loss Attribution Models (Авто-постмортем убыточных сигналов)
# ==============================================================================

@dataclass(frozen=True)
class LossAttributionContext:
    """Context of a failed/contradicted signal for post-mortem analysis."""

    signal_id: str
    ticker: str
    signal_type: str
    direction: str  # LONG, SHORT, UP, DOWN
    entry_price: float
    exit_price: float
    loss_pct: float
    horizon_seconds: int
    subsequent_news: tuple[NewsArticle, ...] = ()
    market_context: str = ""


@dataclass(frozen=True)
class LossAttributionResult:
    """Root-cause analysis and calibration recommendation for a losing signal."""

    signal_id: str
    category: str  # NEWS_SHOCK, MARKET_PULLBACK, LOW_LIQUIDITY_SLIPPAGE, TREND_EXHAUSTION, FALSE_BREAKOUT, OTHER
    category_ru: str
    root_cause: str
    is_preventable: bool
    calibration_suggestion: str
    model_used: str = ""
    tokens_used: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "signal_id": self.signal_id,
            "category": self.category,
            "category_ru": self.category_ru,
            "root_cause": self.root_cause,
            "is_preventable": self.is_preventable,
            "calibration_suggestion": self.calibration_suggestion,
            "model_used": self.model_used,
            "tokens_used": self.tokens_used,
        }


def format_loss_attribution_html(result: LossAttributionResult, ticker: str = "") -> str:
    """Format signal post-mortem into Telegram HTML without emojis."""
    preventable_str = "Да (фильтруемо новостным гейтом)" if result.is_preventable else "Нет (рыночный шум / стохастика)"
    lines = [
        f"<b>Постмортем сигнала · {html.escape(ticker or result.signal_id[:8])}</b>",
        f"• <b>Причина:</b> <b>{html.escape(result.category_ru)}</b> ({html.escape(result.category)})",
        f"• <b>Анализ:</b> {html.escape(result.root_cause)}",
        f"• <b>Предотвратимость:</b> {preventable_str}",
    ]
    if result.calibration_suggestion:
        lines.append(f"• <b>Корректировка:</b> <i>{html.escape(result.calibration_suggestion)}</i>")
    return "\n".join(lines)


# ==============================================================================
# 4. Derivatives & Spread Anomaly Interpretation Models
# ==============================================================================

@dataclass(frozen=True)
class DerivativesAnomalyContext:
    """Context for analyzing term structure, calendar spread, and basis dislocations."""

    chain_id: str
    signal_type: str
    metric_value: float
    baseline_value: float
    z_score: float
    ticker: str = ""
    front_contract: str = ""
    back_contract: str = ""
    market_context: str = ""


@dataclass(frozen=True)
class DerivativesAnomalyResult:
    """Economic explanation and trading setup for a futures/basis dislocation."""

    chain_id: str
    anomaly_title: str
    market_driver: str
    trade_setup: str
    risk_assessment: str
    confidence_score: float = 0.0
    model_used: str = ""
    tokens_used: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "chain_id": self.chain_id,
            "anomaly_title": self.anomaly_title,
            "market_driver": self.market_driver,
            "trade_setup": self.trade_setup,
            "risk_assessment": self.risk_assessment,
            "confidence_score": self.confidence_score,
            "model_used": self.model_used,
            "tokens_used": self.tokens_used,
        }


def format_derivatives_anomaly_html(result: DerivativesAnomalyResult) -> str:
    """Format derivatives anomaly interpretation for Telegram without emojis."""
    lines = [
        f"<b>Структура кривой ({html.escape(result.anomaly_title)})</b>",
        f"• <b>Причина дислокации:</b> {html.escape(result.market_driver)}",
        f"• <b>Торговый сетап:</b> <i>{html.escape(result.trade_setup)}</i>",
    ]
    if result.risk_assessment:
        lines.append(f"• <b>Риск:</b> {html.escape(result.risk_assessment)}")
    return "\n".join(lines)


# ==============================================================================
# 6. Dividend Gap Guard Models (Защита от ложных тревог при дивидендных гэпах)
# ==============================================================================

@dataclass(frozen=True)
class DividendGapContext:
    """Context for checking whether a sudden drop is an ex-dividend gap."""

    ticker: str
    price_change_pct: float
    event_date: str = ""
    ex_dividend_date: str | None = None
    expected_dividend_rub: float | None = None
    dividend_yield_pct: float | None = None
    news_items: tuple[NewsArticle, ...] = ()


@dataclass(frozen=True)
class DividendGapDecision:
    """Decision on whether a price drop is an expected ex-dividend gap."""

    ticker: str
    is_dividend_gap: bool
    dividend_rub: float | None = None
    yield_pct: float | None = None
    should_suppress_short: bool = False
    explanation: str = ""
    confidence_score: float = 0.0
    model_used: str = ""
    tokens_used: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "ticker": self.ticker,
            "is_dividend_gap": self.is_dividend_gap,
            "dividend_rub": self.dividend_rub,
            "yield_pct": self.yield_pct,
            "should_suppress_short": self.should_suppress_short,
            "explanation": self.explanation,
            "confidence_score": self.confidence_score,
            "model_used": self.model_used,
            "tokens_used": self.tokens_used,
        }


def format_dividend_gap_html(decision: DividendGapDecision) -> str:
    """Format dividend gap explanation for Telegram without emojis."""
    lines = [
        f"<b>Дивидендная отсечка ({html.escape(decision.ticker)})</b>"
    ]
    details = []
    if decision.dividend_rub:
        details.append(f"дивиденд: {decision.dividend_rub:g} ₽")
    if decision.yield_pct:
        details.append(f"доходность: {decision.yield_pct:.1f}%")
    if details:
        lines.append(f"• <b>Параметры:</b> {', '.join(details)}")
    if decision.explanation:
        lines.append(f"• <b>Комментарий:</b> {html.escape(decision.explanation)}")
    if decision.should_suppress_short:
        lines.append("• <b>Статус:</b> <i>Плановый технический гэп. Алерты на шорт подавлены.</i>")
    return "\n".join(lines)

