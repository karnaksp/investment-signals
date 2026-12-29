"""Application use cases and ports for LLM-driven signal enrichment."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol

from tinvest_signal_engine.domain.indicators import FIVE_MINUTE_PATTERN_SIGNAL_TYPES
from tinvest_signal_engine.domain.pattern_adaptation import (
    is_directional_pattern_type,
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
    NewsArticle,
    PreMarketBriefingContext,
    PreMarketBriefingResult,
    RecentSignalSummary,
    RetracementGuardContext,
    RetracementGuardDecision,
    SwingLlmContext,
    format_derivatives_anomaly_html,
    format_llm_analysis_html,
    format_llm_analysis_plain,
    format_retracement_guard_html,
    format_swing_reasons_html,
    resolve_benchmark_note,
    resolve_instrument_info,
)
from tinvest_signal_engine.domain.text_utils import truncate_text_ellipsis

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

logger = logging.getLogger(__name__)

DEFAULT_RELEVANT_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "price_jump",
        "confirmed_impulse_long",
        "confirmed_impulse_short",
        *FIVE_MINUTE_PATTERN_SIGNAL_TYPES,
        "volume_spike",
        "trade_rate_spike",
        "open_interest_spike",
        "candle_range_spike",
        "morning_retracement_recommendation",
        "price_volume_range_combo_long",
        "price_volume_range_combo_short",
        "orderbook_imbalance",
        "spread_widening",
        "obi_dynamics",
        "aggressive_trade_burst",
        "futures_positioning",
        "liquidity_vacuum",
        "microstructure_combo_long",
        "microstructure_combo_short",
        "large_trade_print",
    }
)


class NewsProviderPort(Protocol):
    """Port for retrieving recent news articles for an instrument."""

    def get_recent_news(
        self,
        ticker: str,
        *,
        max_age_hours: int = 4,
        limit: int = 5,
        payload: dict[str, Any] | None = None,
    ) -> tuple[NewsArticle, ...]:
        ...


class LlmAnalyzerPort(Protocol):
    """Port for communicating with LLM models."""

    def is_news_relevant(
        self, ticker: str, signal_type: str, news_title: str
    ) -> bool:
        """Fast binary check (YES/NO) whether news is relevant to price move."""
        ...

    def analyze_signal(
        self, context: LlmSignalContext
    ) -> LlmAnalysisResult | None:
        """Deep structured analysis of signal and verified news."""
        ...

    def analyze_position_report(
        self, context: AssetPositionLlmContext
    ) -> AssetPositionAnalysisResult | None:
        """Deep analysis of long/short positioning, macro context, and asset dynamics."""
        ...

    def generate_premarket_briefing(
        self, context: PreMarketBriefingContext
    ) -> PreMarketBriefingResult | None:
        """Synthesize morning pre-market briefing and trading compass."""
        ...

    def evaluate_retracement_guard(
        self, context: RetracementGuardContext
    ) -> RetracementGuardDecision | None:
        """Evaluate whether opening gap is fundamental shock vs technical."""
        ...

    def analyze_loss_attribution(
        self, context: LossAttributionContext
    ) -> LossAttributionResult | None:
        """Post-mortem analysis for losing/contradicted signals."""
        ...

    def interpret_derivatives_anomaly(
        self, context: DerivativesAnomalyContext
    ) -> DerivativesAnomalyResult | None:
        """Explain term structure, calendar spread, or basis dislocation and propose setup."""
        ...

    def check_dividend_gap(
        self, context: DividendGapContext
    ) -> DividendGapDecision | None:
        """Determine whether sudden price drop is an expected ex-dividend gap."""
        ...


class SignalLlmEnrichmentUseCase:
    """Orchestrates smart gating, news retrieval, filtering, and LLM analysis."""

    def __init__(
        self,
        *,
        news_provider: NewsProviderPort,
        llm_analyzer: LlmAnalyzerPort,
        enabled: bool = True,
        min_quality_score: float = 0.65,
        cooldown_seconds: int = 1800,
        relevant_signal_types: frozenset[str] | None = None,
        clock: Callable[[], datetime] | None = None,
        use_llm_news_gatekeeper: bool = True,
        budget_store: Any | None = None,
        market_regime_provider: Callable[[], str] | None = None,
        positioning_provider: Callable[[str, str], str] | None = None,
        calendar_provider: Callable[[], Sequence[str]] | None = None,
        global_quotes_provider: Callable[[], str] | None = None,
        fallback_news_providers: Sequence[NewsProviderPort] = (),
    ) -> None:
        self._news_provider = news_provider
        self._fallback_news_providers = tuple(fallback_news_providers)
        self._llm_analyzer = llm_analyzer
        self._enabled = enabled
        self._min_quality_score = min_quality_score
        self._cooldown_seconds = cooldown_seconds
        self._allow_all_directional_patterns = relevant_signal_types is None
        self._relevant_types = (
            relevant_signal_types
            if relevant_signal_types is not None
            else DEFAULT_RELEVANT_SIGNAL_TYPES
        )
        self._clock = clock or (lambda: datetime.now(tz=UTC))
        self._use_llm_news_gatekeeper = use_llm_news_gatekeeper
        self._budget_store = budget_store
        self._market_regime_provider = market_regime_provider
        self._positioning_provider = positioning_provider
        self._calendar_provider = calendar_provider
        self._global_quotes_provider = global_quotes_provider
        self._last_analysis_at: dict[str, float] = {}
        self._analysis_cache: dict[str, dict[str, Any]] = {}
        self._news_relevance_cache: dict[tuple[str, str], bool] = {}
        self._signal_history: dict[str, list[RecentSignalSummary]] = {}

    @property
    def enabled(self) -> bool:
        return self._enabled

    def _record_signal_history(
        self,
        ticker: str,
        signal_type: str,
        headline_ru: str,
        last_price: float | None,
        price_change_bps: float | None,
        signed_delta_qty: float | None,
    ) -> None:
        clean_t = ticker.upper().strip()
        now = self._clock()
        entries = self._signal_history.setdefault(clean_t, [])
        entries.append(
            RecentSignalSummary(
                detected_at=now,
                signal_type=signal_type,
                summary=truncate_text_ellipsis(headline_ru, 120),
                last_price=last_price,
                price_change_bps=price_change_bps,
                signed_delta_qty=signed_delta_qty,
            )
        )
        cutoff = now.timestamp() - 3600.0
        self._signal_history[clean_t] = [
            e for e in entries if e.detected_at.timestamp() >= cutoff
        ][-10:]

    def _get_recent_signals_history(self, ticker: str) -> tuple[str, ...]:
        clean_t = ticker.upper().strip()
        now = self._clock()
        entries = self._signal_history.get(clean_t, [])
        cutoff = now.timestamp() - 3600.0
        formatted: list[str] = []
        for e in entries:
            if e.detected_at.timestamp() >= cutoff:
                t_str = e.detected_at.strftime("%H:%M")
                parts = [f"{t_str} · {e.signal_type}"]
                if e.summary:
                    parts.append(e.summary)
                if e.last_price is not None:
                    parts.append(f"цена {e.last_price:g}")
                if e.price_change_bps is not None and e.price_change_bps != 0:
                    parts.append(f"{e.price_change_bps:+.1f} б.п.")
                if e.signed_delta_qty is not None and e.signed_delta_qty != 0:
                    sign = "+" if e.signed_delta_qty > 0 else ""
                    parts.append(f"дельта {sign}{e.signed_delta_qty:,.0f}")
                formatted.append(
                    " — ".join(parts[:2])
                    + (f" ({', '.join(parts[2:])})" if len(parts) > 2 else "")
                )
        return tuple(formatted[-5:])

    def _apply_directional_guardrails(
        self, result: LlmAnalysisResult, context: LlmSignalContext
    ) -> LlmAnalysisResult:
        """Sanity guardrail enforcing consistency between raw orderflow/price and LLM recommendations."""
        is_short_flow = (
            (context.price_change_pct is not None and context.price_change_pct <= -0.15)
            or (context.signed_delta_lots is not None and context.signed_delta_lots <= -500)
            or (context.trade_direction in {"вниз", "short", "down"})
            or (
                context.signal_type in FIVE_MINUTE_PATTERN_SIGNAL_TYPES
                and context.signal_type.endswith("_short")
            )
        )
        is_long_flow = (
            (context.price_change_pct is not None and context.price_change_pct >= 0.15)
            or (context.signed_delta_lots is not None and context.signed_delta_lots >= 500)
            or (context.trade_direction in {"вверх", "long", "up"})
            or (
                context.signal_type in FIVE_MINUTE_PATTERN_SIGNAL_TYPES
                and context.signal_type.endswith("_long")
            )
        )

        bias_upper = result.trade_bias.upper()
        action_upper = result.suggested_action.upper()

        # Guardrail 1: Contradictory LONG recommendation during clear downward price/orderflow
        if is_short_flow and bias_upper == "LONG" and action_upper in {"BUY_MOMENTUM", "BREAKOUT_FOLLOW"}:
            logger.warning(
                "Guardrail: Correcting discordant LONG bias on downward orderflow for %s (delta: %s, change: %s%%)",
                context.ticker,
                context.signed_delta_lots,
                context.price_change_pct,
            )
            delta_str = (
                f"{context.signed_delta_lots:+,.0f}"
                if context.signed_delta_lots is not None
                else "отрицательной"
            )
            return LlmAnalysisResult(
                has_catalyst=result.has_catalyst,
                catalyst_summary=result.catalyst_summary,
                reaction_type=result.reaction_type,
                trade_bias="NEUTRAL",
                suggested_action="WAIT_CONFIRMATION",
                risk_factor=(
                    f"Конфликт модели: при преобладании рыночных продаж (дельта {delta_str}) "
                    f"покупка несет повышенный риск продолжения падения. {result.risk_factor}"
                ).strip(),
                invalidation_level=result.invalidation_level,
                market_context_summary=result.market_context_summary,
                confidence_score=min(result.confidence_score, 0.45),
                model_used=result.model_used,
                tokens_used=result.tokens_used,
                orderflow_interpretation=(
                    result.orderflow_interpretation
                    or "Отрицательная дельта / давление продавцов в стакане"
                ),
            )

        # Guardrail 2: Contradictory SHORT recommendation during clear upward price/orderflow
        if is_long_flow and bias_upper == "SHORT" and action_upper in {"BREAKOUT_FOLLOW", "SELL_MOMENTUM"}:
            logger.warning(
                "Guardrail: Correcting discordant SHORT bias on upward orderflow for %s (delta: %s, change: %s%%)",
                context.ticker,
                context.signed_delta_lots,
                context.price_change_pct,
            )
            delta_str = (
                f"{context.signed_delta_lots:+,.0f}"
                if context.signed_delta_lots is not None
                else "положительной"
            )
            return LlmAnalysisResult(
                has_catalyst=result.has_catalyst,
                catalyst_summary=result.catalyst_summary,
                reaction_type=result.reaction_type,
                trade_bias="NEUTRAL",
                suggested_action="WAIT_CONFIRMATION",
                risk_factor=(
                    f"Конфликт модели: при преобладании рыночных покупок (дельта {delta_str}) "
                    f"шорт несет повышенный риск сквиза. {result.risk_factor}"
                ).strip(),
                invalidation_level=result.invalidation_level,
                market_context_summary=result.market_context_summary,
                confidence_score=min(result.confidence_score, 0.45),
                model_used=result.model_used,
                tokens_used=result.tokens_used,
                orderflow_interpretation=(
                    result.orderflow_interpretation
                    or "Положительная дельта / давление покупателей в стакане"
                ),
            )

        # Guardrail 3: Pure symmetric volume spike with no confirmed direction
        is_pure_symmetric_volume = context.signal_type in {"volume_spike", "trade_rate_spike"} and (
            (context.price_change_pct is None or abs(context.price_change_pct) < 0.05)
            and (context.signed_delta_lots is None or abs(context.signed_delta_lots) < 200)
        )
        if is_pure_symmetric_volume and action_upper in {"BUY_MOMENTUM", "BREAKOUT_FOLLOW"}:
            logger.info(
                "Guardrail: Damping aggressive momentum action to WAIT_CONFIRMATION on symmetric volume spike for %s",
                context.ticker,
            )
            return LlmAnalysisResult(
                has_catalyst=result.has_catalyst,
                catalyst_summary=result.catalyst_summary,
                reaction_type=result.reaction_type,
                trade_bias="RANGE" if bias_upper in {"LONG", "SHORT"} else result.trade_bias,
                suggested_action="WAIT_CONFIRMATION",
                risk_factor=(
                    "Направление всплеска объема еще не подтверждено дельтой или выходом из диапазона. "
                    + result.risk_factor
                ).strip(),
                invalidation_level=result.invalidation_level,
                market_context_summary=result.market_context_summary,
                confidence_score=min(result.confidence_score, 0.5),
                model_used=result.model_used,
                tokens_used=result.tokens_used,
                orderflow_interpretation=(
                    result.orderflow_interpretation
                    or "Симметричный всплеск объема без явного перевеса покупателей/продавцов"
                ),
            )

        return result

    def should_analyze(
        self,
        *,
        ticker: str,
        signal_type: str,
        quality_score: float | None = None,
    ) -> bool:
        """Determine whether the signal should trigger an LLM consultation."""
        if not self._enabled:
            return False

        if signal_type not in self._relevant_types and not (
            self._allow_all_directional_patterns and is_directional_pattern_type(signal_type)
        ):
            logger.debug(
                "Skipping LLM analysis for %s: signal_type '%s' not in relevant_types",
                ticker,
                signal_type,
            )
            return False

        if quality_score is not None:
            norm_quality = quality_score / 100.0 if quality_score > 1.0 else quality_score
            if norm_quality < self._min_quality_score:
                logger.info(
                    "Skipping LLM analysis for %s (%s): quality %.2f < min_quality %.2f",
                    ticker,
                    signal_type,
                    norm_quality,
                    self._min_quality_score,
                )
                return False

        now_ts = self._clock().timestamp()
        cache_key = f"{ticker}:{signal_type}"
        last_ts = self._last_analysis_at.get(cache_key)
        if last_ts is not None and (now_ts - last_ts) < self._cooldown_seconds:
            logger.info(
                "Skipping LLM analysis for %s (%s) due to cooldown (%.0fs left)",
                ticker,
                signal_type,
                self._cooldown_seconds - (now_ts - last_ts),
            )
            return False

        return True

    def _select_relevant_news(
        self,
        *,
        ticker: str,
        signal_type: str,
        raw_news: Sequence[NewsArticle],
        targeted_search: bool = False,
    ) -> list[NewsArticle]:
        """Filter candidate news items via deterministic rules or optional LLM gatekeeper."""
        if not raw_news:
            return []
        from tinvest_signal_engine.domain.news_intelligence import (
            is_news_relevant_deterministic,
            is_targeted_search_news_relevant,
        )

        selected: list[NewsArticle] = []
        for item in raw_news:
            title_clean = item.title.strip()
            if not title_clean:
                continue
            news_cache_key = (ticker, title_clean)
            try:
                if not self._use_llm_news_gatekeeper:
                    if targeted_search and item.source_urls:
                        is_rel = True
                    elif targeted_search:
                        is_rel = is_targeted_search_news_relevant(
                            ticker, title_clean, item.summary
                        )
                    else:
                        is_rel = is_news_relevant_deterministic(
                            ticker, title_clean, item.summary
                        )
                elif news_cache_key in self._news_relevance_cache:
                    is_rel = self._news_relevance_cache[news_cache_key]
                else:
                    is_rel = self._llm_analyzer.is_news_relevant(
                        ticker, signal_type, item.title
                    )
                    self._news_relevance_cache[news_cache_key] = is_rel
                    if len(self._news_relevance_cache) > 500:
                        del self._news_relevance_cache[next(iter(self._news_relevance_cache))]
                if is_rel:
                    selected.append(item)
            except Exception as ex:
                logger.warning(
                    "Error checking news relevance for %s: %s", ticker, ex
                )
        return selected

    def enrich_payload(
        self,
        *,
        ticker: str,
        signal_type: str,
        payload: dict[str, Any],
        quality_score: float | None = None,
        headline_ru: str = "",
        signal_id: str | None = None,
    ) -> dict[str, Any]:
        """Perform gated LLM enrichment and return an updated payload dictionary."""
        # Fast path: already enriched
        if "llm_analysis" in payload or payload.get("llm_analysis_html"):
            return payload

        # Check memory cache by signal_id to prevent redundant LLM calls on delivery worker retries
        sig_id = str(signal_id or payload.get("signal_id") or "").strip()
        if sig_id and sig_id in self._analysis_cache:
            return {**payload, **self._analysis_cache[sig_id]}

        if not self.should_analyze(
            ticker=ticker, signal_type=signal_type, quality_score=quality_score
        ):
            return payload

        try:
            # 1. Fetch raw candidate news articles (skip for pure microstructure signals to protect RPM)
            relevant_news: list[NewsArticle] = []
            is_microstructure_only = signal_type in {
                "obi_dynamics",
                "orderbook_imbalance",
                "spread_widening",
                "trade_rate_spike",
            }
            if not is_microstructure_only:
                # Stage 1: Internal bot/NewsHub feeds (wider lookback to catch overnight macro/commodity drivers)
                raw_news = self._news_provider.get_recent_news(
                    ticker, max_age_hours=18, limit=6, payload=payload
                )
                relevant_news = self._select_relevant_news(
                    ticker=ticker,
                    signal_type=signal_type,
                    raw_news=raw_news,
                    targeted_search=False,
                )
                # Stage 2/3: Staged internet RSS and live web-search fallbacks only when Stage 1 misses
                if not relevant_news and self._fallback_news_providers:
                    for fb_provider in self._fallback_news_providers:
                        try:
                            fb_raw = fb_provider.get_recent_news(
                                ticker, max_age_hours=24, limit=4, payload=payload
                            )
                        except Exception as ex:
                            logger.warning(
                                "Fallback news provider %s failed for %s: %s",
                                type(fb_provider).__name__,
                                ticker,
                                ex,
                            )
                            continue
                        relevant_news = self._select_relevant_news(
                            ticker=ticker,
                            signal_type=signal_type,
                            raw_news=fb_raw,
                            targeted_search=True,
                        )
                        if relevant_news:
                            break

            # 3. Stage 2: Deep structured analysis with market context
            inst_name, asset_class = resolve_instrument_info(
                ticker, str(payload.get("class_code") or "")
            )

            price_change = _to_float(
                payload.get("price_change_pct")
                if payload.get("price_change_pct") is not None
                else (
                    float(payload["price_change_bps"]) / 100.0
                    if payload.get("price_change_bps") is not None
                    else None
                )
            )
            vol_ratio = _to_float(
                payload.get("volume_ratio")
                if payload.get("volume_ratio") is not None
                else payload.get("ratio_to_baseline")
            )
            notional = _to_float(
                payload.get("window_notional")
                if payload.get("window_notional") is not None
                else payload.get("notional")
            )
            lots = _to_float(
                payload.get("window_lots")
                if payload.get("window_lots") is not None
                else payload.get("lots")
            )
            last_price = _to_float(
                payload.get("last_price")
                if payload.get("last_price") is not None
                else payload.get("current_price")
            )
            spread_bps = _to_float(payload.get("spread_bps"))
            obi = _to_float(
                payload.get("obi")
                if payload.get("obi") is not None
                else payload.get("orderbook_imbalance")
            )
            direction = str(
                payload.get("direction")
                or payload.get("trade_direction")
                or (
                    "вверх"
                    if price_change and price_change > 0
                    else "вниз"
                    if price_change and price_change < 0
                    else ""
                )
            )

            signed_delta = _to_float(
                payload.get("signed_delta_qty")
                if payload.get("signed_delta_qty") is not None
                else payload.get("signed_delta")
            )
            delta_ratio = _to_float(payload.get("delta_ratio"))
            delta_ratio_pct = (delta_ratio * 100.0) if delta_ratio is not None else None
            price_change_bps = _to_float(payload.get("price_change_bps"))
            benchmark_note = resolve_benchmark_note(ticker)
            recent_history = self._get_recent_signals_history(ticker)

            effective_headline = headline_ru or str(payload.get("interpretation_ru") or "")

            # Record this signal into rolling history for subsequent signals
            self._record_signal_history(
                ticker,
                signal_type,
                effective_headline,
                last_price,
                price_change_bps,
                signed_delta,
            )

            session_price_context = str(payload.get("session_price_context") or "")
            if signal_type in FIVE_MINUTE_PATTERN_SIGNAL_TYPES and not session_price_context:
                inv_px = _to_float(payload.get("invalidation_price"))
                tgt_px = _to_float(payload.get("target_price"))
                trig_c = _to_float(payload.get("trigger_close"))
                conf = payload.get("confluence_signals")
                conf_note = (
                    f" Совпадение с паттернами: {', '.join(str(x) for x in conf)}."
                    if isinstance(conf, list) and conf
                    else ""
                )
                if signal_type == "bull_trap_short":
                    r_lo = _to_float(payload.get("range_low"))
                    r_hi = _to_float(payload.get("range_high"))
                    peak = _to_float(payload.get("fakeout_peak"))
                    cons_m = _to_float(payload.get("consolidation_minutes"))
                    fl_atr = _to_float(payload.get("flush_atr_multiple"))
                    if r_lo is not None and r_hi is not None and peak is not None and trig_c is not None:
                        session_price_context = (
                            f"Паттерн 5m ложного пробоя вверх (bull trap short): база накопления "
                            f"[{r_lo:g} .. {r_hi:g}] ({cons_m or 0:.0f} мин), снятие ликвидности до пика "
                            f"{peak:g} и резкий возврат-слив с закрытием на {trig_c:g} "
                            f"({fl_atr or 0:.1f}x ATR); отмена шорта — закрепление выше {peak:g}"
                            + (f", ориентир цели {tgt_px:g}." if tgt_px is not None else ".")
                            + conf_note
                        )
                elif signal_type == "bear_trap_long":
                    r_lo = _to_float(payload.get("range_low"))
                    r_hi = _to_float(payload.get("range_high"))
                    sp_lo = _to_float(payload.get("spring_low"))
                    cons_m = _to_float(payload.get("consolidation_minutes"))
                    if r_lo is not None and r_hi is not None and sp_lo is not None and trig_c is not None:
                        session_price_context = (
                            f"Паттерн 5m Spring / ложного пробоя дна (bear trap long): база [{r_lo:g} .. {r_hi:g}] "
                            f"({cons_m or 0:.0f} мин), сбор стопов под базой до {sp_lo:g} и выкуп с закрытием на "
                            f"{trig_c:g}; отмена лонга — уход ниже {sp_lo:g}"
                            + (f", ориентир цели {tgt_px:g}." if tgt_px is not None else ".")
                            + conf_note
                        )
                elif signal_type.startswith("absorption_pinbar_"):
                    ext = _to_float(payload.get("extremum_price"))
                    wick = _to_float(payload.get("wick_ratio"))
                    if ext is not None and trig_c is not None:
                        session_price_context = (
                            f"Паттерн 5m лимитного поглощения ({signal_type}): у экстремума {ext:g} "
                            f"сформирована тень отбоя {(wick or 0) * 100:.0f}% на повышенном объёме с переворотом дельты, "
                            f"закрытие {trig_c:g}; стоп за {ext:g}"
                            + (f", ориентир цели {tgt_px:g}." if tgt_px is not None else ".")
                            + conf_note
                        )
                elif signal_type.startswith("ib_sweep_"):
                    ib_lo = _to_float(payload.get("ib_low"))
                    ib_hi = _to_float(payload.get("ib_high"))
                    sw = _to_float(payload.get("sweep_extreme"))
                    if ib_lo is not None and ib_hi is not None and sw is not None and trig_c is not None:
                        session_price_context = (
                            f"Паттерн 5m ложного выноса утреннего баланса 10:00–11:00 МСК [{ib_lo:g} .. {ib_hi:g}]: "
                            f"вынос до {sw:g} и возврат внутрь коридора на {trig_c:g}; стоп за {sw:g}"
                            + (f", цель возврата к середине баланса {tgt_px:g}." if tgt_px is not None else ".")
                            + conf_note
                        )
                elif signal_type.startswith("impulse_shelf_"):
                    sh_lo = _to_float(payload.get("shelf_low"))
                    sh_hi = _to_float(payload.get("shelf_high"))
                    imp_bps = _to_float(payload.get("impulse_bps"))
                    if sh_lo is not None and sh_hi is not None and trig_c is not None:
                        session_price_context = (
                            f"Паттерн 5m продолжения тренда (импульс {imp_bps or 0:.0f} б.п. -> плоская полка "
                            f"[{sh_lo:g} .. {sh_hi:g}] с падением объёма -> пробой добоя на {trig_c:g}); "
                            f"отмена сценария за полкой {inv_px or 0:g}"
                            + (f", цель второй ноги {tgt_px:g}." if tgt_px is not None else ".")
                            + conf_note
                        )
                elif signal_type.startswith("oi_squeeze_breakout_"):
                    b_lo = _to_float(payload.get("box_low"))
                    b_hi = _to_float(payload.get("box_high"))
                    oi_d = _to_float(payload.get("open_interest_delta"))
                    if b_lo is not None and b_hi is not None and trig_c is not None:
                        session_price_context = (
                            f"Паттерн 5m пробоя сжатия волатильности [{b_lo:g} .. {b_hi:g}] на входе новых денег "
                            f"(прирост открытого интереса ΔOI +{oi_d or 0:.0f}) с закрытием на {trig_c:g}; "
                            f"уровень отмены {inv_px or 0:g}"
                            + (f", расчётная цель {tgt_px:g}." if tgt_px is not None else ".")
                            + conf_note
                        )
                elif signal_type in {"pdl_sweep_long", "pdh_sweep_short"}:
                    swept = _to_float(payload.get("swept_level"))
                    sw_ext = _to_float(payload.get("sweep_extreme"))
                    lvl_label = "минимума предыдущей сессии (PDL)" if signal_type == "pdl_sweep_long" else "максимума предыдущей сессии (PDH)"
                    if swept is not None and sw_ext is not None and trig_c is not None:
                        session_price_context = (
                            f"Паттерн 5m первого за день снятия ликвидности за уровнем {lvl_label} {swept:g}: "
                            f"ложный прокол до {sw_ext:g} и разворот дельты с возвратом цены на {trig_c:g}; "
                            f"жёсткий стоп за экстремумом {inv_px or sw_ext:g}"
                            + (f", ориентир цели {tgt_px:g}." if tgt_px is not None else ".")
                            + conf_note
                        )
                elif signal_type.startswith("us_judas_"):
                    eu_lo = _to_float(payload.get("eu_low"))
                    eu_hi = _to_float(payload.get("eu_high"))
                    sw_ext = _to_float(payload.get("sweep_extreme"))
                    if eu_lo is not None and eu_hi is not None and sw_ext is not None and trig_c is not None:
                        session_price_context = (
                            f"Паттерн 5m US Open Judas Swing (16:30–17:50 МСК): ложный вынос премаркет-диапазона "
                            f"13:30–16:25 МСК [{eu_lo:g} .. {eu_hi:g}] до {sw_ext:g} и резкий возврат внутрь "
                            f"на {trig_c:g}; стоп за пиком ловушки {inv_px or sw_ext:g}"
                            + (f", цель возврата к середине коридора {tgt_px:g}." if tgt_px is not None else ".")
                            + conf_note
                        )
                elif signal_type.startswith("trapped_aggressor_"):
                    ext = _to_float(payload.get("extremum_price"))
                    tr_d = _to_float(payload.get("trapped_delta_qty"))
                    if ext is not None and trig_c is not None:
                        session_price_context = (
                            f"Паттерн 5m Footprint-поглощения запертого агрессора ({signal_type}): "
                            f"на предыдущей свече у экстремума {ext:g} застряла крупная рыночная дельта "
                            f"{tr_d or 0:+.0f}, текущая свеча полностью поглотила тело с переворотом потока "
                            f"и закрытием на {trig_c:g}; стоп за {inv_px or ext:g}"
                            + (f", расчётная цель {tgt_px:g}." if tgt_px is not None else ".")
                            + conf_note
                        )
                elif signal_type.startswith("fvg_retest_"):
                    f_lo = _to_float(payload.get("fvg_low"))
                    f_hi = _to_float(payload.get("fvg_high"))
                    disp = _to_float(payload.get("displacement_body_atr"))
                    if f_lo is not None and f_hi is not None and trig_c is not None:
                        session_price_context = (
                            f"Паттерн 5m первого ретеста институционального имбаланса FVG [{f_lo:g} .. {f_hi:g}] "
                            f"(импульс разрыва {disp or 0:.1f}x ATR): цена протестировала незаполненную зону "
                            f"и отбилась по тренду с закрытием {trig_c:g}; отмена за границей FVG {inv_px or 0:g}"
                            + (f", цель продолжения {tgt_px:g}." if tgt_px is not None else ".")
                            + conf_note
                        )
                elif signal_type.startswith("cross_metal_lead_lag_"):
                    ldr = str(payload.get("leader_ticker") or "GD")
                    l_bps = _to_float(payload.get("leader_move_bps"))
                    f_bps = _to_float(payload.get("follower_move_bps"))
                    lag = _to_float(payload.get("lag_bps"))
                    if trig_c is not None:
                        session_price_context = (
                            f"Межрыночный паттерн 5m Lead-Lag ({ldr} -> {ticker}): фьючерс на золото {ldr} "
                            f"сделал импульс {l_bps or 0:+.0f} б.п. за 15 мин, тогда как {ticker} отстал "
                            f"({f_bps or 0:+.0f} б.п., отставание по бете {lag or 0:+.0f} б.п.) и начал "
                            f"импульс догона с закрытием {trig_c:g}; стоп {inv_px or 0:g}"
                            + (f", расчётная цель догона {tgt_px:g}." if tgt_px is not None else ".")
                            + conf_note
                        )

            oi_delta = _to_float(
                payload.get("open_interest_delta")
                if payload.get("open_interest_delta") is not None
                else payload.get("oi_delta")
            )
            if not session_price_context:
                session_price_context = _build_generic_structure_context(
                    signal_type,
                    payload,
                    oi_delta=oi_delta,
                    price_change_pct=price_change,
                )

            positioning_context = str(payload.get("moex_positioning_badge_ru") or "").strip()
            if not positioning_context and self._positioning_provider is not None:
                try:
                    positioning_context = str(
                        self._positioning_provider(ticker, direction) or ""
                    ).strip()
                except Exception:
                    positioning_context = ""

            crowd_parts = [
                str(payload.get(k) or "").strip()
                for k in (
                    "crowd_divergence_badge_ru",
                    "news_anomaly_badge_ru",
                    "global_venue_context_ru",
                )
            ]
            crowd_context = " · ".join(part for part in crowd_parts if part)

            effective_market_regime = str(payload.get("market_regime") or "")
            if not effective_market_regime and self._market_regime_provider is not None:
                try:
                    effective_market_regime = self._market_regime_provider() or ""
                except Exception:
                    effective_market_regime = ""

            context = LlmSignalContext(
                ticker=ticker,
                signal_type=signal_type,
                instrument_name=inst_name,
                asset_class=asset_class,
                notional_rub=notional,
                lots=lots,
                last_price=last_price,
                spread_bps=spread_bps,
                price_change_pct=price_change,
                volume_ratio=vol_ratio,
                orderbook_imbalance=obi,
                trade_direction=direction,
                headline_ru=effective_headline,
                news_items=tuple(relevant_news[:3]),
                market_regime=effective_market_regime,
                signed_delta_lots=signed_delta,
                delta_ratio_pct=delta_ratio_pct,
                underlying_benchmark=benchmark_note,
                recent_signals_history=recent_history,
                session_price_context=session_price_context,
                open_interest_delta=oi_delta,
                positioning_context=positioning_context,
                crowd_context=crowd_context,
            )

            cache_key = f"{ticker}:{signal_type}"
            result: LlmAnalysisResult | None = None
            response_cache_key = ""
            if self._budget_store is not None:
                from tinvest_signal_engine.domain.llm_budget import build_llm_cache_key
                from tinvest_signal_engine.domain.news_intelligence import (
                    build_deterministic_signal_analysis,
                )

                response_cache_key = build_llm_cache_key(
                    ticker=ticker,
                    signal_type=signal_type,
                    direction=direction,
                    regime=effective_market_regime,
                    news_titles=tuple(n.title for n in relevant_news[:3]),
                )
                cached_dict = self._budget_store.get_cached(response_cache_key)
                if cached_dict is not None:
                    result = LlmAnalysisResult(
                        has_catalyst=bool(cached_dict.get("has_catalyst")),
                        catalyst_summary=str(cached_dict.get("catalyst_summary") or ""),
                        reaction_type=str(cached_dict.get("reaction_type") or "TECHNICAL_FLOW"),
                        trade_bias=str(cached_dict.get("trade_bias") or "NEUTRAL"),
                        suggested_action=str(cached_dict.get("suggested_action") or "WAIT_CONFIRMATION"),
                        risk_factor=str(cached_dict.get("risk_factor") or ""),
                        invalidation_level=str(cached_dict.get("invalidation_level") or ""),
                        market_context_summary=str(cached_dict.get("market_context_summary") or ""),
                        confidence_score=float(cached_dict.get("confidence_score") or 0.0),
                        model_used="cache",
                        tokens_used=0,
                        orderflow_interpretation=str(cached_dict.get("orderflow_interpretation") or ""),
                    )
                elif not self._budget_store.allow(feature="signal_enrichment", estimated_tokens=1500):
                    logger.info("LLM daily budget reached for signal_enrichment; using deterministic fallback")
                    result = build_deterministic_signal_analysis(context, reason="daily_budget_exhausted")

            if result is None:
                result = self._llm_analyzer.analyze_signal(context)
                if result is not None and self._budget_store is not None:
                    self._budget_store.record_usage(
                        feature="signal_enrichment",
                        tokens_used=max(0, int(result.tokens_used or 0)) or 900,
                    )
                    if response_cache_key:
                        self._budget_store.set_cached(response_cache_key, result.to_dict())
            if result is None:
                if self._budget_store is not None:
                    from tinvest_signal_engine.domain.news_intelligence import (
                        build_deterministic_signal_analysis,
                    )

                    result = build_deterministic_signal_analysis(context, reason="llm_unavailable")
                else:
                    # Set temporary backoff cooldown so retries don't hammer Gemini during quota exhaustion
                    self._last_analysis_at[cache_key] = self._clock().timestamp()
                    unavail_res = {"llm_analysis_status": "unavailable"}
                    if sig_id:
                        self._analysis_cache[sig_id] = unavail_res
                    return {**payload, **unavail_res}

            # Apply directional guardrails enforcing consistency with raw tape
            result = self._apply_directional_guardrails(result, context)
            if is_volatility_context_detector(signal_type):
                result = LlmAnalysisResult(
                    has_catalyst=result.has_catalyst,
                    catalyst_summary=result.catalyst_summary,
                    reaction_type=result.reaction_type,
                    trade_bias="NEUTRAL",
                    suggested_action="WAIT_CONFIRMATION",
                    risk_factor=result.risk_factor,
                    invalidation_level=result.invalidation_level,
                    market_context_summary=result.market_context_summary,
                    confidence_score=result.confidence_score,
                    model_used=result.model_used,
                    tokens_used=result.tokens_used,
                    orderflow_interpretation=result.orderflow_interpretation,
                )

            # Update cooldown timestamp
            self._last_analysis_at[cache_key] = self._clock().timestamp()

            html_block = format_llm_analysis_html(result, news_items=context.news_items)
            plain_block = format_llm_analysis_plain(result)

            res = {
                "llm_analysis": result.to_dict(),
                "llm_analysis_status": "completed",
                "llm_analysis_html": html_block,
                "llm_analysis_plain": plain_block,
            }
            if sig_id:
                self._analysis_cache[sig_id] = res
                if len(self._analysis_cache) > 500:
                    del self._analysis_cache[next(iter(self._analysis_cache))]

        except Exception as ex:
            logger.warning("LLM enrichment failed for %s: %s", ticker, ex)
            return payload
        else:
            return {
                **payload,
                **res,
            }

    def analyze_asset_positions(
        self, payload: dict[str, Any]
    ) -> AssetPositionAnalysisResult | None:
        """Analyze a daily long/short position card payload."""
        if not self._enabled:
            return None

        commodity = str(payload.get("commodity") or "").strip().lower()
        if not commodity:
            return None

        commodity_name = _COMMODITY_RU_NAMES.get(commodity, commodity.upper())
        trading_day = str(payload.get("trading_day") or "")
        previous_day = str(payload.get("previous_day") or "")
        source_exchange = str(payload.get("source_exchange") or "")

        sections = payload.get("sections") or []
        sections_summary_lines: list[str] = []
        for sec in sections:
            src = sec.get("source", "Exchange")
            period = "день" if sec.get("period") == "daily" else "неделя"
            sections_summary_lines.append(f"Площадка {src} ({period}):")
            for grp in sec.get("groups", []):
                cat = grp.get("category", "")
                cat_ru = _CATEGORY_RU_NAMES.get(cat, cat)
                longs = int(grp.get("longs") or 0)
                shorts = int(grp.get("shorts") or 0)
                prev_longs = int(grp.get("previous_longs") or 0)
                prev_shorts = int(grp.get("previous_shorts") or 0)
                d_long = longs - prev_longs
                d_short = shorts - prev_shorts
                total = longs + shorts
                long_pct = round(longs / total * 100) if total > 0 else 0
                sections_summary_lines.append(
                    f"  - {cat_ru}: Лонги {long_pct}% ({longs:,}, Δ={d_long:+d}), "
                    f"Шорты {100 - long_pct}% ({shorts:,}, Δ={d_short:+d})"
                )

        # Fetch recent news for this commodity
        raw_news = self._news_provider.get_recent_news(
            commodity.upper(), max_age_hours=24, limit=4, payload=payload
        )

        context = AssetPositionLlmContext(
            commodity=commodity,
            commodity_name=commodity_name,
            source_exchange=source_exchange,
            trading_day=trading_day,
            previous_day=previous_day,
            sections_summary="\n".join(sections_summary_lines),
            recent_news=raw_news,
        )

        try:
            return self._llm_analyzer.analyze_position_report(context)
        except Exception as ex:
            logger.warning("LLM position analysis failed for %s: %s", commodity, ex)
            return None

    def enrich_retracement_signal(
        self, payload: dict[str, Any], *, ticker: str
    ) -> dict[str, Any]:
        """Evaluate Morning Retracement Guard (filter out gaps caused by fundamental shocks)."""
        if not self._enabled:
            return payload

        gap_dir = payload.get("expected_direction") or "down"
        entry_p = _to_float(payload.get("entry_reference_price")) or 0.0
        target_p = _to_float(payload.get("target_price")) or 0.0
        prob = _to_float(payload.get("target_probability", payload.get("model_probability"))) or 0.5
        gap_pct = abs((target_p - entry_p) / entry_p * 100.0) if entry_p > 0 else 0.0

        # Retrieve recent news for ticker
        news = self._news_provider.get_recent_news(ticker, max_age_hours=12, limit=4, payload=payload)

        context = RetracementGuardContext(
            ticker=ticker,
            gap_direction=gap_dir,
            gap_pct=round(gap_pct, 2),
            model_probability=prob,
            entry_reference_price=entry_p,
            target_price=target_p,
            news_items=news,
        )

        try:
            decision = self._llm_analyzer.evaluate_retracement_guard(context)
            if decision:
                return {
                    **payload,
                    "retracement_guard": decision.to_dict(),
                    "retracement_guard_html": format_retracement_guard_html(decision),
                }
        except Exception as ex:
            logger.warning("Retracement guard evaluation failed for %s: %s", ticker, ex)

        return payload

    def enrich_derivatives_anomaly(
        self,
        payload: dict[str, Any],
        *,
        chain_id: str,
        signal_type: str,
        z_score: float,
        metric_value: float,
        baseline_value: float,
        ticker: str = "",
    ) -> dict[str, Any]:
        """Explain term structure, calendar spread or basis anomaly and suggest trade setup."""
        if not self._enabled:
            return payload

        front = payload.get("front_contract") or payload.get("leg1_ticker") or ""
        back = payload.get("back_contract") or payload.get("leg2_ticker") or ""
        context = DerivativesAnomalyContext(
            chain_id=chain_id,
            signal_type=signal_type,
            metric_value=metric_value,
            baseline_value=baseline_value,
            z_score=z_score,
            ticker=ticker,
            front_contract=front,
            back_contract=back,
        )

        try:
            result = self._llm_analyzer.interpret_derivatives_anomaly(context)
            if result:
                return {
                    **payload,
                    "derivatives_interpretation": result.to_dict(),
                    "derivatives_interpretation_html": format_derivatives_anomaly_html(result),
                }
        except Exception as ex:
            logger.warning("Derivatives anomaly interpretation failed for %s (%s): %s", chain_id, signal_type, ex)

        return payload

    def check_dividend_gap(
        self,
        *,
        ticker: str,
        price_change_pct: float,
        payload: dict[str, Any] | None = None,
    ) -> DividendGapDecision | None:
        """Check whether a sharp downward price move is a planned dividend cutoff."""
        if not self._enabled or price_change_pct >= -1.0:
            return None

        p = payload or {}
        news = self._news_provider.get_recent_news(ticker, max_age_hours=24, limit=3, payload=p)
        context = DividendGapContext(
            ticker=ticker,
            price_change_pct=price_change_pct,
            event_date=self._clock().strftime("%Y-%m-%d"),
            news_items=news,
        )

        try:
            return self._llm_analyzer.check_dividend_gap(context)
        except Exception as ex:
            logger.warning("Dividend gap check failed for %s: %s", ticker, ex)
            return None

    def generate_premarket_briefing(
        self, context: PreMarketBriefingContext
    ) -> PreMarketBriefingResult | None:
        """Synthesize daily pre-market briefing."""
        if not self._enabled:
            return None
        try:
            return self._llm_analyzer.generate_premarket_briefing(context)
        except Exception as ex:
            logger.warning("Pre-market briefing generation failed: %s", ex)
            return None

    def analyze_loss_attribution(
        self, context: LossAttributionContext
    ) -> LossAttributionResult | None:
        """Run post-mortem analysis for a failed signal."""
        if not self._enabled:
            return None
        try:
            return self._llm_analyzer.analyze_loss_attribution(context)
        except Exception as ex:
            logger.warning("Loss attribution analysis failed for %s: %s", context.signal_id, ex)
            return None

    def enrich_swing_candidate(
        self,
        cand: Any,
        *,
        positioning_note_ru: str = "",
    ) -> dict[str, str]:
        """Enrich a SWING setup via senior LLM and 3-stage news/web reason lookup (fail-open)."""
        if not self._enabled:
            return {}
        analyze_fn = getattr(self._llm_analyzer, "analyze_swing_signal", None)
        if not callable(analyze_fn):
            return {}
        if self._budget_store is not None and not self._budget_store.allow(
            feature="signal_enrichment", estimated_tokens=1800
        ):
            logger.info("LLM daily budget reached for SWING enrichment of %s", cand.ticker)
            return {}

        ticker = str(getattr(cand, "ticker", "") or "").upper().strip()
        signal_type = str(getattr(cand, "signal_type", "") or "").strip()
        direction = str(getattr(cand, "direction", "long") or "long")
        holding_window_ru = str(getattr(cand, "holding_window_ru", "") or "")
        inst_id = str(getattr(cand, "instrument_id", "") or "")
        class_code = inst_id.split("_", maxsplit=1)[1] if "_" in inst_id else ""
        inst_name, asset_class = resolve_instrument_info(ticker, class_code)

        # Stage 1: Internal bot/NewsHub feeds (72h window for multi-day swing context)
        relevant_news: list[NewsArticle] = []
        try:
            raw_news = self._news_provider.get_recent_news(ticker, max_age_hours=72, limit=6)
            relevant_news = self._select_relevant_news(
                ticker=ticker,
                signal_type=signal_type,
                raw_news=raw_news,
                targeted_search=False,
            )
        except Exception as ex:
            logger.warning("Swing Stage-1 news lookup failed for %s: %s", ticker, ex)

        # Stage 2: Google News fallback when internal feeds are empty
        if not relevant_news and self._fallback_news_providers:
            for fb_provider in self._fallback_news_providers:
                if callable(getattr(fb_provider, "search_swing_macro_and_events", None)):
                    continue
                try:
                    fb_raw = fb_provider.get_recent_news(ticker, max_age_hours=72, limit=4)
                except Exception as ex:
                    logger.warning(
                        "Swing fallback news provider %s failed for %s: %s",
                        type(fb_provider).__name__,
                        ticker,
                        ex,
                    )
                    continue
                relevant_news = self._select_relevant_news(
                    ticker=ticker,
                    signal_type=signal_type,
                    raw_news=fb_raw,
                    targeted_search=True,
                )
                if relevant_news:
                    break

        # Stage 3: ALWAYS query live internet for world backdrop & upcoming events on SWING setups
        web_macro_context_parts: list[str] = []
        seen_titles = {a.title.strip().lower() for a in relevant_news if a.title}
        for fb_provider in self._fallback_news_providers:
            swing_search_fn = getattr(fb_provider, "search_swing_macro_and_events", None)
            if not callable(swing_search_fn):
                continue
            try:
                web_items = swing_search_fn(
                    ticker=ticker,
                    instrument_name=inst_name,
                    direction=direction,
                    holding_window_ru=holding_window_ru,
                )
            except Exception as ex:
                logger.warning(
                    "Swing live web macro search %s failed for %s: %s",
                    type(fb_provider).__name__,
                    ticker,
                    ex,
                )
                continue
            for art in web_items:
                summary_txt = str(getattr(art, "summary", "") or getattr(art, "title", "") or "").strip()
                if summary_txt:
                    web_macro_context_parts.append(summary_txt)
                t_key = str(getattr(art, "title", "") or "").strip().lower()
                if t_key and t_key not in seen_titles:
                    seen_titles.add(t_key)
                    relevant_news.append(art)

        regime_summary = ""
        if self._market_regime_provider is not None:
            try:
                regime_summary = str(self._market_regime_provider() or "").strip()
            except Exception:
                regime_summary = ""

        global_quotes_summary = ""
        if self._global_quotes_provider is not None:
            try:
                global_quotes_summary = str(self._global_quotes_provider() or "").strip()
            except Exception:
                global_quotes_summary = ""

        calendar_events: tuple[str, ...] = ()
        if self._calendar_provider is not None:
            try:
                calendar_events = tuple(
                    str(item).strip()
                    for item in (self._calendar_provider() or ())
                    if str(item).strip()
                )[:8]
            except Exception:
                calendar_events = ()

        from tinvest_signal_engine.domain.signal_horizon import (
            humanize_swing_positioning_ru,
            humanize_swing_setup_ru,
        )

        context = SwingLlmContext(
            ticker=ticker,
            signal_type=signal_type,
            direction=direction,
            holding_window_ru=holding_window_ru,
            instrument_name=inst_name,
            asset_class=asset_class,
            entry_low=float(getattr(cand, "entry_low", 0.0) or 0.0),
            entry_high=float(getattr(cand, "entry_high", 0.0) or 0.0),
            entry_mid=float(getattr(cand, "entry_mid", 0.0) or 0.0),
            tp1_price=float(getattr(cand, "tp1_price", 0.0) or 0.0),
            tp2_price=float(getattr(cand, "tp2_price", 0.0) or 0.0),
            stop_price=float(getattr(cand, "stop_price", 0.0) or 0.0),
            potential_pct=float(getattr(cand, "potential_pct", 0.0) or 0.0),
            risk_reward=float(getattr(cand, "risk_reward", 0.0) or 0.0),
            human_setup_hint_ru=humanize_swing_setup_ru(cand),
            raw_pattern_notes_ru="; ".join(str(r) for r in (getattr(cand, "confluence_reasons_ru", ()) or ())[:4]),
            positioning_summary_ru=humanize_swing_positioning_ru(
                positioning_note_ru, direction
            ),
            underlying_benchmark=resolve_benchmark_note(ticker),
            news_items=tuple(relevant_news[:4]),
            market_regime_summary_ru=regime_summary,
            global_quotes_summary_ru=global_quotes_summary,
            upcoming_calendar_events_ru=calendar_events,
            web_macro_context_ru="\n".join(web_macro_context_parts[:2]),
        )
        try:
            result = analyze_fn(context)
        except Exception as ex:
            logger.warning("Swing LLM enrichment failed for %s: %s", ticker, ex)
            return {}
        if result is None:
            return {}
        if self._budget_store is not None:
            self._budget_store.record_usage(
                feature="signal_enrichment",
                tokens_used=max(0, int(result.tokens_used or 0)) or 900,
            )
        raw_align = str(getattr(result, "event_alignment", "") or "").strip().lower()
        if raw_align not in {"supports", "none", "contradicts"}:
            raw_align = "supports" if bool(getattr(result, "has_catalyst", False)) else "none"
        supported = bool(
            getattr(result, "event_catalyst_supported", False)
            or (getattr(result, "has_catalyst", False) and raw_align != "contradicts")
        )
        return {
            "idea_summary_ru": str(result.idea_summary_ru or "").strip(),
            "reasons_html": format_swing_reasons_html(result, news_items=relevant_news[:4]),
            "risk_summary_ru": str(result.risk_summary_ru or "").strip(),
            "model_used": str(result.model_used or ""),
            "event_catalyst_supported": supported,
            "event_alignment": raw_align,
            "upcoming_events_impact_ru": str(getattr(result, "upcoming_events_impact_ru", "") or "").strip(),
            "reject_reason_ru": str(getattr(result, "reject_reason_ru", "") or "").strip(),
        }



_COMMODITY_RU_NAMES: dict[str, str] = {
    "gold": "Золото",
    "silver": "Серебро",
    "platinum": "Платина",
    "palladium": "Палладий",
    "copper": "Медь",
    "wti": "Нефть WTI",
    "brent": "Нефть Brent",
    "natural_gas": "Газ Henry Hub",
    "wheat_srw": "Пшеница SRW",
    "usd_rub": "Доллар / рубль",
    "cny_rub": "Юань / рубль",
    "eur_rub": "Евро / рубль",
}

_CATEGORY_RU_NAMES: dict[str, str] = {
    "broker_clients": "Через брокеров (клиенты)",
    "direct_members": "Напрямую на бирже (проф. участники)",
    "managed_money": "Фонды (Managed Money / спекулянты)",
    "producers_merchants": "Производители и торговцы (хеджеры)",
    "swap_dealers": "Своп-дилеры",
    "other_reportables": "Другие крупные участники",
    "nonreportable": "Мелкие участники (розница)",
    "individuals": "Физические лица",
    "legal_entities": "Юридические лица",
}


def _build_generic_structure_context(
    signal_type: str,
    payload: dict[str, Any],
    *,
    oi_delta: float | None,
    price_change_pct: float | None,
) -> str:
    """Build factual level/OI structure hints for anomalies and promoted patterns."""
    bits: list[str] = []
    r_lo = _to_float(payload.get("range_low"))
    r_hi = _to_float(payload.get("range_high"))
    if r_lo is not None and r_hi is not None:
        bits.append(f"диапазон [{r_lo:g} .. {r_hi:g}]")
    for key, label in (
        ("swept_level", "снятый уровень"),
        ("sweep_extreme", "экстремум выноса"),
        ("fakeout_peak", "пик ложного выноса"),
        ("spring_low", "минимум выноса"),
    ):
        val = _to_float(payload.get(key))
        if val is not None:
            bits.append(f"{label} {val:g}")
    tr_d = _to_float(payload.get("trapped_delta_qty"))
    if tr_d is not None and tr_d != 0:
        bits.append(f"запертая дельта {tr_d:+,.0f}")
    wick = _to_float(payload.get("wick_ratio"))
    if wick is not None and wick > 0:
        bits.append(f"тень отбоя {wick * 100:.0f}%")
    entry_px = _to_float(
        payload.get("entry_price")
        if payload.get("entry_price") is not None
        else payload.get("trigger_close")
    )
    if entry_px is not None:
        bits.append(f"ориентир входа {entry_px:g}")
    tgt_px = _to_float(payload.get("target_price"))
    if tgt_px is not None:
        bits.append(f"цель {tgt_px:g}")
    inv_px = _to_float(
        payload.get("invalidation_price")
        if payload.get("invalidation_price") is not None
        else payload.get("stop_price")
    )
    if inv_px is not None:
        bits.append(f"отмена/стоп {inv_px:g}")

    if oi_delta is not None and oi_delta != 0 and price_change_pct is not None and abs(price_change_pct) >= 0.05:
        if price_change_pct > 0 and oi_delta > 0:
            bits.append("рост цены на притоке нового открытого интереса (инициативный набор длинных позиций)")
        elif price_change_pct > 0 and oi_delta < 0:
            bits.append("рост цены на падении открытого интереса (закрытие коротких позиций / срабатывание стопов шортистов)")
        elif price_change_pct < 0 and oi_delta > 0:
            bits.append("снижение цены на росте открытого интереса (инициативный набор коротких позиций)")
        else:
            bits.append("снижение цены на падении открытого интереса (ликвидация и выход длинных позиций по стопам)")

    if not bits:
        return ""
    return f"Структура сигнала ({signal_type}): " + ", ".join(bits) + "."


def _to_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (ValueError, TypeError):
        return None
