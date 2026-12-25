"""Pure domain cross-exchange arbitrage & session-handover detectors (Shadow Lab + live)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.global_venues import (
    BasisHistoryStats,
    CrossVenueComparison,
    CrossVenueSignal,
    ExternalVenueQuote,
    compute_cross_venue_snapshot,
    lookup_local_price,
)
from tinvest_signal_engine.domain.indicators.wave2_patterns import (
    is_us_session_linked_ticker,
)
from tinvest_signal_engine.domain.number_format import signed_float
from tinvest_signal_engine.domain.text_utils import format_display_ticker
from tinvest_signal_engine.domain.us_market_calendar import (
    NY_TZ,
    is_us_extended_session_open,
    is_us_market_trading_day,
    is_us_premarket_quote_fresh,
    is_us_premarket_session_open,
    is_us_session_quote_fresh,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from tinvest_signal_engine.domain.global_venues import CrossVenueSnapshot

CROSS_VENUE_ARBITRAGE_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "neo_basis_zscore_reversion_long",
        "neo_basis_zscore_reversion_short",
        "local_crypto_venue_spread_long",
        "local_crypto_venue_spread_short",
        "okx_funding_crowding_fade_long",
        "okx_funding_crowding_fade_short",
        "synthetic_rub_metal_parity_long",
        "synthetic_rub_metal_parity_short",
        "us_premarket_neo_lead_lag_long",
        "us_premarket_neo_lead_lag_short",
        "us_cash_open_convergence_long",
        "us_cash_open_convergence_short",
        "asia_eu_handover_long",
        "asia_eu_handover_short",
        "post_clearing_us_catchup_long",
        "post_clearing_us_catchup_short",
        "weekend_neo_anchor_fade_long",
        "weekend_neo_anchor_fade_short",
    }
)

ALL_CROSS_VENUE_SHADOW_SIGNAL_TYPES: frozenset[str] = CROSS_VENUE_ARBITRAGE_SIGNAL_TYPES | frozenset(
    {
        "global_crypto_lead_lag_long",
        "global_crypto_lead_lag_short",
        "us_close_anchor_reversion_long",
        "us_close_anchor_reversion_short",
        "global_metal_anchor_divergence_long",
        "global_metal_anchor_divergence_short",
    }
)

FAST_CRYPTO_SHADOW_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "global_crypto_lead_lag_long",
        "global_crypto_lead_lag_short",
        "local_crypto_venue_spread_long",
        "local_crypto_venue_spread_short",
        "okx_funding_crowding_fade_long",
        "okx_funding_crowding_fade_short",
    }
)

# Live-only types requiring OKX L2 orderbook / trade tape / open interest history
# (no historical backfill available -> standard live accumulation: n >= 20 across >= 3 days).
CROSS_VENUE_LIVE_ONLY_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "global_crypto_lead_lag_long",
        "global_crypto_lead_lag_short",
        "okx_funding_crowding_fade_long",
        "okx_funding_crowding_fade_short",
    }
)

# US session-bound signals that must not re-fire after cooldown on an unchanged anchor quote.
FROZEN_REF_GUARD_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "us_premarket_neo_lead_lag_long",
        "us_premarket_neo_lead_lag_short",
        "us_cash_open_convergence_long",
        "us_cash_open_convergence_short",
        "post_clearing_us_catchup_long",
        "post_clearing_us_catchup_short",
    }
)


def build_cross_venue_ref_signature(
    external_symbol: str,
    anchor_price: float,
    now_utc: datetime,
) -> tuple[str, str, float]:
    """Build per-NY-day signature identifying an external reference quote value."""
    dt = now_utc if now_utc.tzinfo is not None else now_utc.replace(tzinfo=UTC)
    ny_day = dt.astimezone(NY_TZ).date().isoformat()
    return (ny_day, (external_symbol or "").strip().upper(), round(float(anchor_price), 6))


_FORTS_MONTH_CODES = frozenset("FGHJKMNQUVXZ")

CROSS_VENUE_FORTS_ROOTS: frozenset[str] = frozenset(
    {"GD", "SV", "GL", "BR", "BM", "NG", "PT", "PD"}
)

CROSS_VENUE_LOCAL_TICKERS: frozenset[str] = frozenset(
    {
        "BTCUSDPERPA",
        "ETHUSDPERPA",
        "SOLUSDPERPA",
        "XRPUSDPERPA",
        "TRXUSDPERPA",
        "BTCUSDF",
        "ETHUSDF",
        "SOLUSDF",
        "NVDAPERPA",
        "TSLAPERPA",
        "AMDPERPA",
        "AAPLPERPA",
        "AMZNPERPA",
        "GOOGLPERPA",
        "MSTRPERPA",
        "COINPERPA",
        "INTCPERPA",
        "MUPERPA",
        "NBISPERPA",
        "HOODPERPA",
        "NFLXPERPA",
        "SP500F",
        "QQQF",
        "LKOH",
        "ROSN",
        "PLZL",
        "GMKN",
        "NVTK",
        "GLDRUBF",
        "SLVRUBF",
    }
)


def is_cross_venue_local_ticker(ticker: str) -> bool:
    """Return True if ``ticker`` participates in cross-venue arbitrage or handover detectors."""
    clean = (ticker or "").strip().upper().split("_", maxsplit=1)[0]
    if not clean:
        return False
    if clean in CROSS_VENUE_LOCAL_TICKERS:
        return True
    return (
        len(clean) == 4
        and clean[2] in _FORTS_MONTH_CODES
        and clean[3].isdigit()
        and clean[:2] in CROSS_VENUE_FORTS_ROOTS
    )

_MSK_OFFSET = timedelta(hours=3)
_CRYPTO_TRIPLE_MAP: tuple[tuple[str, str, str], ...] = (
    ("BTC-USDT-SWAP", "BTCUSDperpA", "BTCUSDF"),
    ("ETH-USDT-SWAP", "ETHUSDperpA", "ETHUSDF"),
    ("SOL-USDT-SWAP", "SOLUSDperpA", "SOLUSDF"),
)


def _to_msk(now_utc: datetime) -> datetime:
    dt = now_utc if now_utc.tzinfo is not None else now_utc.replace(tzinfo=UTC)
    return dt.astimezone(UTC) + _MSK_OFFSET


def _fmt_bps(val: float) -> str:
    return "0 б.п." if abs(val) < 0.5 else f"{signed_float(val, 0)} б.п."


def _fmt_pct(val: float, decimals: int = 2) -> str:
    thresh = 0.5 * (10 ** (-decimals))
    return f"{0.0:.{decimals}f}%" if abs(val) < thresh else f"{signed_float(val, decimals)}%"


def detect_neo_basis_zscore_reversion(
    comparisons: Sequence[CrossVenueComparison],
    *,
    min_deviation_bps: float = 80.0,
    min_abs_z: float = 2.5,
    max_abs_bps: float = 1500.0,
) -> list[CrossVenueSignal]:
    """Detect Neo US / SP500F / QQQF basis deviating sharply from own rolling median."""
    out: list[CrossVenueSignal] = []
    for c in comparisons:
        if (
            c.asset_group != "us_equity"
            or c.basis_bps is None
            or c.median_basis_bps is None
            or c.basis_zscore is None
            or c.anchor_price is None
        ):
            continue
        dev = c.basis_bps - c.median_basis_bps
        if abs(dev) < min_deviation_bps or abs(c.basis_bps) > max_abs_bps or abs(c.basis_zscore) < min_abs_z:
            continue
        is_long = dev < 0
        sig_type = "neo_basis_zscore_reversion_long" if is_long else "neo_basis_zscore_reversion_short"
        direction_ru = "дешевле нормы" if is_long else "дороже нормы"
        out.append(
            CrossVenueSignal(
                signal_type=sig_type,
                ticker=c.local_ticker,
                venue=c.venue,
                external_symbol=c.external_symbol,
                entry_price=c.local_price,
                anchor_price=c.anchor_price,
                basis_bps=round(dev, 1),
                reason_ru=(
                    f"{format_display_ticker(c.local_ticker)} базис {_fmt_bps(c.basis_bps)} (норма {_fmt_bps(c.median_basis_bps)}, "
                    f"Z={signed_float(c.basis_zscore, 1)}) — {direction_ru} на {_fmt_bps(dev)}"
                ),
            )
        )
    return out


def detect_local_crypto_venue_spread(
    quotes: Sequence[ExternalVenueQuote],
    moex_prices: Mapping[str, Mapping[str, float]],
    *,
    min_local_spread_bps: float = 25.0,
    max_spread_bps: float = 500.0,
) -> list[CrossVenueSignal]:
    """Triple crypto arbitrage: OKX <-> Neo perp <-> MOEX perp."""
    okx_by_sym = {q.symbol: q for q in quotes if q.venue == "OKX" and q.price > 0}
    out: list[CrossVenueSignal] = []
    for ext_sym, neo_tk, moex_tk in _CRYPTO_TRIPLE_MAP:
        oq = okx_by_sym.get(ext_sym)
        if oq is None:
            continue
        neo_hit = lookup_local_price(neo_tk, moex_prices)
        moex_hit = lookup_local_price(moex_tk, moex_prices)
        if neo_hit is None or moex_hit is None:
            continue
        neo_sym, neo_px, _ = neo_hit
        moex_sym, moex_px, _ = moex_hit
        mid_local = (neo_px + moex_px) * 0.5
        if mid_local <= 0:
            continue
        spread_bps = ((neo_px - moex_px) / mid_local) * 10_000.0
        if abs(spread_bps) < min_local_spread_bps or abs(spread_bps) > max_spread_bps:
            continue
        neo_basis = ((neo_px - oq.price) / oq.price) * 10_000.0
        moex_basis = ((moex_px - oq.price) / oq.price) * 10_000.0
        # Trade the local leg that deviates further from OKX back toward OKX
        if abs(neo_basis) >= abs(moex_basis):
            trade_sym, trade_px, trade_basis, peer_sym = neo_sym, neo_px, neo_basis, moex_sym
        else:
            trade_sym, trade_px, trade_basis, peer_sym = moex_sym, moex_px, moex_basis, neo_sym
        if abs(trade_basis) < 10.0:
            continue
        is_long = trade_basis < 0
        sig_type = "local_crypto_venue_spread_long" if is_long else "local_crypto_venue_spread_short"
        disp_neo = format_display_ticker(neo_sym)
        disp_moex = format_display_ticker(moex_sym)
        disp_trade = format_display_ticker(trade_sym)
        disp_peer = format_display_ticker(peer_sym)
        out.append(
            CrossVenueSignal(
                signal_type=sig_type,
                ticker=trade_sym,
                venue="OKX",
                external_symbol=ext_sym,
                entry_price=trade_px,
                anchor_price=oq.price,
                basis_bps=round(trade_basis, 1),
                reason_ru=(
                    f"Тройной спред {disp_neo} ↔ {disp_moex} {_fmt_bps(spread_bps)}; "
                    f"{disp_trade} от OKX {_fmt_bps(trade_basis)} (дальше чем {disp_peer})"
                ),
            )
        )
    return out


def detect_okx_funding_crowding_fade(
    quotes: Sequence[ExternalVenueQuote],
    comparisons: Sequence[CrossVenueComparison],
    *,
    min_funding_bps: float = 3.0,
    min_oi_usd: float = 50_000_000.0,
    min_basis_bps: float = 15.0,
) -> list[CrossVenueSignal]:
    """Fade crowded OKX funding + high OI when aggressive tape turns against the crowd."""
    okx_map = {q.symbol: q for q in quotes if q.venue == "OKX" and q.asset_group == "crypto"}
    out: list[CrossVenueSignal] = []
    for c in comparisons:
        if c.venue != "OKX" or c.asset_group != "crypto" or c.basis_bps is None:
            continue
        oq = okx_map.get(c.external_symbol)
        if oq is None or oq.funding_rate_bps is None or oq.open_interest_usd is None or oq.tape is None:
            continue
        if oq.open_interest_usd < min_oi_usd:
            continue
        buy_pct = oq.tape.buy_ratio_pct
        if oq.funding_rate_bps >= min_funding_bps and buy_pct <= 42.0 and c.basis_bps >= min_basis_bps:
            out.append(
                CrossVenueSignal(
                    signal_type="okx_funding_crowding_fade_short",
                    ticker=c.local_ticker,
                    venue="OKX",
                    external_symbol=c.external_symbol,
                    entry_price=c.local_price,
                    anchor_price=oq.price,
                    basis_bps=c.basis_bps,
                    reason_ru=(
                        f"Перегрев лонгов OKX {c.external_symbol}: фандинг {_fmt_bps(oq.funding_rate_bps)}, "
                        f"покупки {buy_pct:.0f}%, премия {format_display_ticker(c.local_ticker)} {_fmt_bps(c.basis_bps)}"
                    ),
                )
            )
        elif oq.funding_rate_bps <= -min_funding_bps and buy_pct >= 58.0 and c.basis_bps <= -min_basis_bps:
            out.append(
                CrossVenueSignal(
                    signal_type="okx_funding_crowding_fade_long",
                    ticker=c.local_ticker,
                    venue="OKX",
                    external_symbol=c.external_symbol,
                    entry_price=c.local_price,
                    anchor_price=oq.price,
                    basis_bps=c.basis_bps,
                    reason_ru=(
                        f"Перегрев шортов OKX {c.external_symbol}: фандинг {_fmt_bps(oq.funding_rate_bps)}, "
                        f"покупки {buy_pct:.0f}%, дисконт {format_display_ticker(c.local_ticker)} {_fmt_bps(c.basis_bps)}"
                    ),
                )
            )
    return out


def detect_synthetic_rub_metal_parity(
    comparisons: Sequence[CrossVenueComparison],
    *,
    min_z_deviation_bps: float = 35.0,
    min_abs_z: float = 2.0,
    cold_start_min_bps: float = 95.0,
    max_abs_bps: float = 600.0,
) -> list[CrossVenueSignal]:
    """Detect synthetic RUB/g gold/silver parity dislocations (GL vs GD*Si/31.1, GLDRUBF/SLVRUBF)."""
    out: list[CrossVenueSignal] = []
    for c in comparisons:
        if c.asset_group != "metals_rub" or c.basis_bps is None or c.anchor_price is None:
            continue
        if abs(c.basis_bps) > max_abs_bps:
            continue
        use_z = c.basis_zscore is not None and c.median_basis_bps is not None and c.basis_sample_count >= 20
        if use_z:
            dev = c.basis_bps - (c.median_basis_bps or 0.0)
            if abs(dev) < min_z_deviation_bps or abs(c.basis_zscore or 0.0) < min_abs_z:
                continue
            is_long = dev < 0
            basis_val = round(dev, 1)
            reason = (
                f"{c.local_ticker} vs синтетика {c.external_symbol}: базис {_fmt_bps(c.basis_bps)} "
                f"(норма {_fmt_bps(c.median_basis_bps or 0.0)}, Z={signed_float(c.basis_zscore or 0.0, 1)})"
            )
        else:
            if abs(c.basis_bps) < cold_start_min_bps:
                continue
            is_long = c.basis_bps < 0
            basis_val = c.basis_bps
            reason = (
                f"{c.local_ticker} {('ниже' if is_long else 'выше')} синтетики "
                f"{c.external_symbol} ({c.anchor_price:.1f} ₽) на {_fmt_bps(c.basis_bps)}"
            )
        sig_type = "synthetic_rub_metal_parity_long" if is_long else "synthetic_rub_metal_parity_short"
        out.append(
            CrossVenueSignal(
                signal_type=sig_type,
                ticker=c.local_ticker,
                venue=c.venue,
                external_symbol=c.external_symbol,
                entry_price=c.local_price,
                anchor_price=c.anchor_price,
                basis_bps=basis_val,
                reason_ru=reason,
            )
        )
    return out


def detect_us_premarket_neo_lead_lag(
    quotes: Sequence[ExternalVenueQuote],
    moex_prices: Mapping[str, Mapping[str, float]],
    *,
    now_utc: datetime,
    min_premarket_move_pct: float = 1.0,
    min_gap_bps: float = 70.0,
    flat_drift_bps: float = 120.0,
) -> list[CrossVenueSignal]:
    """US trading days 04:00–09:30 ET: fresh US premarket move vs lagging Neo, or Neo drift."""
    if not is_us_premarket_session_open(now_utc):
        return []
    out: list[CrossVenueSignal] = []
    for q in quotes:
        if (
            q.asset_group != "us_equity"
            or not is_us_premarket_quote_fresh(q, now_utc)
            or q.premarket_price is None
            or q.official_close is None
        ):
            continue
        pre_mv_pct = ((q.premarket_price - q.official_close) / q.official_close) * 100.0
        for lt in q.local_tickers:
            hit = lookup_local_price(lt, moex_prices)
            if hit is None:
                continue
            local_sym, local_px, local_chg = hit
            if local_chg is None:
                continue
            gap_bps = (pre_mv_pct - local_chg) * 100.0
            if abs(pre_mv_pct) >= min_premarket_move_pct and abs(gap_bps) >= min_gap_bps and gap_bps * pre_mv_pct > 0:
                is_long = gap_bps > 0
                sig_type = "us_premarket_neo_lead_lag_long" if is_long else "us_premarket_neo_lead_lag_short"
                out.append(
                    CrossVenueSignal(
                        signal_type=sig_type,
                        ticker=local_sym,
                        venue=q.venue,
                        external_symbol=q.symbol,
                        entry_price=local_px,
                        anchor_price=q.premarket_price,
                        basis_bps=round(gap_bps, 1),
                        reason_ru=(
                            f"Премаркет США {q.symbol} {_fmt_pct(pre_mv_pct)}, "
                            f"а {local_sym} {_fmt_pct(local_chg)} (лаг {_fmt_bps(gap_bps)})"
                        ),
                    )
                )
            elif abs(pre_mv_pct) < 0.3 and abs(local_chg) * 100.0 >= flat_drift_bps:
                is_long = local_chg < 0
                drift_bps = round(-local_chg * 100.0, 1)
                sig_type = "us_premarket_neo_lead_lag_long" if is_long else "us_premarket_neo_lead_lag_short"
                out.append(
                    CrossVenueSignal(
                        signal_type=sig_type,
                        ticker=local_sym,
                        venue=q.venue,
                        external_symbol=q.symbol,
                        entry_price=local_px,
                        anchor_price=q.premarket_price,
                        basis_bps=drift_bps,
                        reason_ru=(
                            f"Дрейф {local_sym} {_fmt_pct(local_chg)} при флэте премаркета "
                            f"{q.symbol} ({_fmt_pct(pre_mv_pct)}) — возврат к якорю"
                        ),
                    )
                )
    return out


def detect_us_cash_open_convergence(
    quotes: Sequence[ExternalVenueQuote],
    comparisons: Sequence[CrossVenueComparison],
    *,
    now_utc: datetime,
    min_basis_bps: float = 65.0,
) -> list[CrossVenueSignal]:
    """US trading days 16:25–17:05 MSK: convergence to US cash tape / VWAP on open."""
    msk = _to_msk(now_utc)
    hm = msk.hour * 60 + msk.minute
    if (
        msk.weekday() >= 5
        or not is_us_market_trading_day(now_utc)
        or not (16 * 60 + 25 <= hm <= 17 * 60 + 5)
    ):
        return []
    quotes_by_sym = {q.symbol: q for q in quotes}
    out: list[CrossVenueSignal] = []
    for c in comparisons:
        if c.asset_group not in {"us_equity", "metals", "energy"} or c.basis_bps is None:
            continue
        if c.asset_group == "us_equity":
            ext_q = quotes_by_sym.get(c.external_symbol)
            if ext_q is not None and not is_us_session_quote_fresh(ext_q, now_utc):
                continue
        if abs(c.basis_bps) < min_basis_bps or abs(c.basis_bps) > 1200.0:
            continue
        if c.basis_sample_count >= 20 and c.basis_zscore is not None and abs(c.basis_zscore) < 1.8:
            continue
        ref_px = c.vwap or c.anchor_price or c.external_price
        is_long = c.basis_bps < 0
        sig_type = "us_cash_open_convergence_long" if is_long else "us_cash_open_convergence_short"
        out.append(
            CrossVenueSignal(
                signal_type=sig_type,
                ticker=c.local_ticker,
                venue=c.venue,
                external_symbol=c.external_symbol,
                entry_price=c.local_price,
                anchor_price=ref_px,
                basis_bps=c.basis_bps,
                reason_ru=(
                    f"Открытие США: {c.local_ticker} vs {c.venue} {c.external_symbol} "
                    f"базис {_fmt_bps(c.basis_bps)} (сведение к VWAP/кэшу)"
                ),
            )
        )
    return out


def detect_asia_eu_handover(
    quotes: Sequence[ExternalVenueQuote],
    moex_prices: Mapping[str, Mapping[str, float]],
    *,
    now_utc: datetime,
    min_gap_pct: float = 0.8,
) -> list[CrossVenueSignal]:
    """Mon–Fri 09:50–10:30 MSK: China SHFE close & EU DAX/Brent open vs thin MOEX morning move."""
    msk = _to_msk(now_utc)
    hm = msk.hour * 60 + msk.minute
    if msk.weekday() >= 5 or not (9 * 60 + 50 <= hm <= 10 * 60 + 30):
        return []
    targets: dict[str, tuple[str, ...]] = {
        "SHFE:AU1!": ("GD",),
        "SHFE:AG1!": ("SV",),
        "TVC:UKOIL": ("BR",),
    }
    out: list[CrossVenueSignal] = []
    for q in quotes:
        locals_for = targets.get(q.symbol)
        if not locals_for or q.change_pct is None:
            continue
        for lt in locals_for:
            hit = lookup_local_price(lt, moex_prices)
            if hit is None:
                continue
            local_sym, local_px, local_chg = hit
            if local_chg is None:
                continue
            gap_pct = q.change_pct - local_chg
            if abs(gap_pct) < min_gap_pct:
                continue
            is_long = gap_pct > 0
            sig_type = "asia_eu_handover_long" if is_long else "asia_eu_handover_short"
            out.append(
                CrossVenueSignal(
                    signal_type=sig_type,
                    ticker=local_sym,
                    venue=q.venue,
                    external_symbol=q.symbol,
                    entry_price=local_px,
                    anchor_price=q.price,
                    basis_bps=round(gap_pct * 100.0, 1),
                    reason_ru=(
                        f"Эстафета Азия/ЕС: {q.venue} {q.symbol} {_fmt_pct(q.change_pct)} "
                        f"vs утренний {local_sym} {_fmt_pct(local_chg)} (Δ {_fmt_pct(gap_pct)})"
                    ),
                )
            )
    return out


def detect_post_clearing_us_catchup(
    quotes: Sequence[ExternalVenueQuote],
    moex_prices: Mapping[str, Mapping[str, float]],
    *,
    now_utc: datetime,
    min_ext_5m_pct: float = 0.4,
    min_gap_bps: float = 35.0,
) -> list[CrossVenueSignal]:
    """Mon–Fri 18:50–19:15 MSK: external 5m move during 18:45–19:00 FORTS clearing catch-up."""
    msk = _to_msk(now_utc)
    hm = msk.hour * 60 + msk.minute
    if msk.weekday() >= 5 or not (18 * 60 + 50 <= hm <= 19 * 60 + 15):
        return []
    out: list[CrossVenueSignal] = []
    for q in quotes:
        if q.asset_group not in {"us_equity", "metals", "energy", "crypto"}:
            continue
        if q.asset_group == "us_equity" and (
            not is_us_extended_session_open(now_utc)
            or not is_us_session_quote_fresh(q, now_utc)
        ):
            continue
        ext_5m = q.change_5m_pct
        if ext_5m is None or abs(ext_5m) < min_ext_5m_pct:
            continue
        for lt in q.local_tickers:
            hit = lookup_local_price(lt, moex_prices)
            if hit is None:
                continue
            local_sym, local_px, _ = hit
            if not is_us_session_linked_ticker(local_sym):
                continue
            rec = next(
                (r for k, r in moex_prices.items() if k.split("_", maxsplit=1)[0].upper() == local_sym.upper()),
                None,
            )
            local_5m = float(rec.get("change_5m_pct") or 0.0) if rec else 0.0
            gap_bps = (ext_5m - local_5m) * 100.0
            if abs(gap_bps) < min_gap_bps or gap_bps * ext_5m <= 0:
                continue
            is_long = gap_bps > 0
            sig_type = "post_clearing_us_catchup_long" if is_long else "post_clearing_us_catchup_short"
            out.append(
                CrossVenueSignal(
                    signal_type=sig_type,
                    ticker=local_sym,
                    venue=q.venue,
                    external_symbol=q.symbol,
                    entry_price=local_px,
                    anchor_price=q.price,
                    basis_bps=round(gap_bps, 1),
                    reason_ru=(
                        f"После клиринга: {q.venue} {q.symbol} за 5м {_fmt_pct(ext_5m)} "
                        f"vs {local_sym} {_fmt_pct(local_5m)} (догон {_fmt_bps(gap_bps)})"
                    ),
                )
            )
    return out


def detect_weekend_neo_anchor_fade(
    comparisons: Sequence[CrossVenueComparison],
    *,
    now_utc: datetime,
    min_drift_bps: float = 150.0,
    active_tier1_news_tickers: frozenset[str] = frozenset(),
) -> list[CrossVenueSignal]:
    """Sat–Sun MSK: fade Neo US drift from Friday close/post when no Tier-1 news is active."""
    msk = _to_msk(now_utc)
    if msk.weekday() < 5:
        return []
    news_upper = {t.strip().upper() for t in active_tier1_news_tickers if t}
    out: list[CrossVenueSignal] = []
    for c in comparisons:
        if c.asset_group != "us_equity" or c.basis_bps is None or c.anchor_price is None:
            continue
        tk_u = c.local_ticker.upper()
        if any(n == tk_u or tk_u.startswith(n) for n in news_upper):
            continue
        if c.basis_sample_count >= 20 and c.median_basis_bps is not None:
            dev = c.basis_bps - c.median_basis_bps
            if abs(dev) < min_drift_bps or (c.basis_zscore is not None and abs(c.basis_zscore) < 2.0):
                continue
            basis_val = round(dev, 1)
            is_long = dev < 0
            detail = (
                f"Выходной дрейф {c.local_ticker}: базис {_fmt_bps(c.basis_bps)} "
                f"(норма {_fmt_bps(c.median_basis_bps)}, без Tier-1 новостей)"
            )
        else:
            if abs(c.basis_bps) < min_drift_bps:
                continue
            basis_val = c.basis_bps
            is_long = c.basis_bps < 0
            detail = (
                f"Выходной дрейф {c.local_ticker} от якоря США ({c.anchor_label}) "
                f"на {_fmt_bps(c.basis_bps)} без Tier-1 новостей"
            )
        sig_type = "weekend_neo_anchor_fade_long" if is_long else "weekend_neo_anchor_fade_short"
        out.append(
            CrossVenueSignal(
                signal_type=sig_type,
                ticker=c.local_ticker,
                venue=c.venue,
                external_symbol=c.external_symbol,
                entry_price=c.local_price,
                anchor_price=c.anchor_price,
                basis_bps=basis_val,
                reason_ru=detail,
            )
        )
    return out


def evaluate_cross_venue_arbitrage_signals(
    quotes: Sequence[ExternalVenueQuote],
    snapshot: CrossVenueSnapshot,
    moex_prices: Mapping[str, Mapping[str, float]],
    *,
    now_utc: datetime,
    active_tier1_news_tickers: frozenset[str] = frozenset(),
    weekend_only: bool = False,
) -> tuple[CrossVenueSignal, ...]:
    """Run applicable cross-venue arbitrage & session-handover detectors and deduplicate."""
    raw: list[CrossVenueSignal] = []
    # Always evaluate 24/7 crypto arbitrage
    raw.extend(detect_local_crypto_venue_spread(quotes, moex_prices))
    raw.extend(detect_okx_funding_crowding_fade(quotes, snapshot.comparisons))
    if weekend_only:
        raw.extend(
            detect_weekend_neo_anchor_fade(
                snapshot.comparisons,
                now_utc=now_utc,
                active_tier1_news_tickers=active_tier1_news_tickers,
            )
        )
    else:
        raw.extend(detect_neo_basis_zscore_reversion(snapshot.comparisons))
        raw.extend(detect_synthetic_rub_metal_parity(snapshot.comparisons))
        raw.extend(detect_us_premarket_neo_lead_lag(quotes, moex_prices, now_utc=now_utc))
        raw.extend(detect_us_cash_open_convergence(quotes, snapshot.comparisons, now_utc=now_utc))
        raw.extend(detect_asia_eu_handover(quotes, moex_prices, now_utc=now_utc))
        raw.extend(detect_post_clearing_us_catchup(quotes, moex_prices, now_utc=now_utc))

    seen: set[tuple[str, str]] = set()
    deduped: list[CrossVenueSignal] = []
    for sig in raw:
        key = (sig.signal_type, sig.ticker.upper())
        if key in seen:
            continue
        seen.add(key)
        deduped.append(sig)
    deduped.sort(key=lambda s: abs(s.basis_bps), reverse=True)
    return tuple(deduped)


def collect_cross_venue_shadow_signals(
    quotes: Sequence[ExternalVenueQuote],
    moex_prices: Mapping[str, Mapping[str, float]],
    *,
    now_utc: datetime,
    basis_stats: Mapping[str, BasisHistoryStats] | None = None,
    weekend_only: bool = False,
    active_tier1_news_tickers: frozenset[str] = frozenset(),
) -> tuple[CrossVenueSignal, ...]:
    """Single source of truth for shadow, backtest, and detector-1 cross-venue signals."""
    snap = compute_cross_venue_snapshot(
        quotes,
        moex_prices,
        basis_stats=basis_stats,
        updated_at=now_utc.isoformat(),
    )
    legacy = [
        sig
        for sig in snap.signals
        if not weekend_only or sig.signal_type.startswith("global_crypto_lead_lag_")
    ]
    arb = evaluate_cross_venue_arbitrage_signals(
        quotes,
        snap,
        moex_prices,
        now_utc=now_utc,
        active_tier1_news_tickers=active_tier1_news_tickers,
        weekend_only=weekend_only,
    )
    seen: set[tuple[str, str]] = set()
    merged: list[CrossVenueSignal] = []
    for sig in (*legacy, *arb):
        key = (sig.signal_type, sig.ticker.upper())
        if key in seen:
            continue
        seen.add(key)
        merged.append(sig)
    merged.sort(key=lambda s: abs(s.basis_bps), reverse=True)
    return tuple(merged)
