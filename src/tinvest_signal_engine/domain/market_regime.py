"""Pure domain models and deterministic classifier for the Russian market regime."""

from __future__ import annotations

import html
import math
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, time
from enum import StrEnum
from zoneinfo import ZoneInfo

from tinvest_signal_engine.domain.us_market_calendar import is_us_market_trading_day

_MSK = ZoneInfo("Europe/Moscow")


class MoexSessionPhase(StrEnum):
    MORNING_THIN = "MORNING_THIN_07_10"
    OPENING_AUCTION = "OPENING_AUCTION_0950_1000"
    MAIN_OPEN = "MAIN_OPEN_10_1030"
    MAIN_ACTIVE = "MAIN_ACTIVE"
    DAY_CLEARING = "DAY_CLEARING_1400"
    US_OPEN = "US_OPEN_1630"
    CLOSE_AUCTION = "CLOSE_AUCTION_1840"
    EVENING_CLEARING = "EVENING_CLEARING_1850"
    EVENING_SESSION = "EVENING_SESSION_19_2350"
    WEEKEND_THIN = "WEEKEND_THIN_SESSION"
    CLOSED = "CLOSED"


class EquityRegime(StrEnum):
    TREND_UP = "TREND_UP"
    TREND_DOWN = "TREND_DOWN"
    RANGE = "RANGE"
    RISK_OFF_STRESS = "RISK_OFF_STRESS"
    THIN_SESSION = "THIN_SESSION"


class FxContourRegime(StrEnum):
    RUB_WEAKENING = "RUB_WEAKENING"
    RUB_STRENGTHENING = "RUB_STRENGTHENING"
    FX_NEUTRAL = "FX_NEUTRAL"
    FX_STRESS = "FX_STRESS"


@dataclass(frozen=True, slots=True)
class GlobalQuote:
    """Latest normalized snapshot of one global benchmark quote."""

    symbol: str
    label_ru: str
    price: float
    change_pct: float | None = None
    currency: str = "USD"
    source: str = "yahoo"
    captured_at: datetime | None = None
    market_time: datetime | None = None
    market_closed: bool = False

    def to_dict(self) -> dict[str, object]:
        return {
            "symbol": self.symbol,
            "label_ru": self.label_ru,
            "price": self.price,
            "change_pct": self.change_pct,
            "currency": self.currency,
            "source": self.source,
            "captured_at": self.captured_at.isoformat() if self.captured_at else None,
            "market_time": self.market_time.isoformat() if self.market_time else None,
            "market_closed": self.market_closed,
        }

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> GlobalQuote:
        raw_ts = data.get("captured_at")
        captured = datetime.fromisoformat(str(raw_ts)) if raw_ts else None
        raw_mt = data.get("market_time")
        market_time = datetime.fromisoformat(str(raw_mt)) if raw_mt else None
        raw_chg = data.get("change_pct")
        market_closed = bool(data.get("market_closed", False))
        change_pct = float(raw_chg) if (raw_chg is not None and not market_closed) else None
        return cls(
            symbol=str(data["symbol"]),
            label_ru=str(data.get("label_ru") or data["symbol"]),
            price=float(data["price"]),  # type: ignore[arg-type]
            change_pct=change_pct,
            currency=str(data.get("currency") or "USD"),
            source=str(data.get("source") or "yahoo"),
            captured_at=captured,
            market_time=market_time,
            market_closed=market_closed,
        )


COMMODITY_SPOT_OVERLAY_MAP: dict[str, tuple[str, str]] = {
    "GC=F": ("OANDA:XAUUSD", "Золото (спот)"),
    "SI=F": ("OANDA:XAGUSD", "Серебро (спот)"),
    "PL=F": ("TVC:PLATINUM", "Платина (спот)"),
    "PA=F": ("TVC:PALLADIUM", "Палладий (спот)"),
    "HG=F": ("OANDA:XCUUSD", "Медь (спот)"),
    "BZ=F": ("TVC:UKOIL", "Brent (спот)"),
    "NG=F": ("OANDA:NATGASUSD", "Газ Henry Hub (спот)"),
}


def is_global_quote_market_closed(
    symbol: str,
    market_time: datetime | None,
    now: datetime,
    *,
    exchange_tz: str | None = None,
) -> bool:
    """Return True when a global benchmark has stopped trading (holiday/weekend/off-session)."""
    if market_time is None:
        return False
    mt_utc = market_time.replace(tzinfo=UTC) if market_time.tzinfo is None else market_time.astimezone(UTC)
    now_utc = now.replace(tzinfo=UTC) if now.tzinfo is None else now.astimezone(UTC)
    age_h = (now_utc - mt_utc).total_seconds() / 3600.0
    sym = (symbol or "").upper()
    if sym.endswith("-USD"):
        return age_h > 6.0
    if sym.endswith(("=F", "=X")):
        return age_h > 2.5
    try:
        tz = ZoneInfo(exchange_tz) if exchange_tz else UTC
    except Exception:
        tz = UTC
    return now_utc.astimezone(tz).date() != mt_utc.astimezone(tz).date() and age_h > 2.5


def apply_commodity_spot_overlay(
    quotes: Sequence[GlobalQuote],
    venue_quotes: Sequence[object],
    *,
    now: datetime | None = None,
) -> tuple[GlobalQuote, ...]:
    """Overlay rollover-free spot prices from global venue cache while honoring closed-market state."""
    by_sym: dict[str, object] = {}
    for vq in venue_quotes or ():
        vsym = str(getattr(vq, "symbol", "") or "").upper()
        if vsym:
            by_sym[vsym] = vq

    out: list[GlobalQuote] = []
    for q in quotes:
        closed = bool(q.market_closed)
        if not closed and now is not None and q.market_time is not None:
            sym_u = q.symbol.upper()
            if sym_u.endswith(("=F", "=X", "-USD")):
                closed = is_global_quote_market_closed(sym_u, q.market_time, now)
        chg: float | None = None if closed else q.change_pct
        base_q = replace(q, market_closed=closed, change_pct=chg)

        spot_spec = COMMODITY_SPOT_OVERLAY_MAP.get(q.symbol.upper())
        if spot_spec is not None:
            spot_sym, spot_label = spot_spec
            vq = by_sym.get(spot_sym.upper())
            if vq is not None:
                raw_px = getattr(vq, "price", None)
                try:
                    spot_px = float(raw_px) if raw_px is not None else 0.0
                except (TypeError, ValueError):
                    spot_px = 0.0
                if math.isfinite(spot_px) and spot_px > 0.0:
                    spot_chg: float | None
                    if closed:
                        spot_chg = None
                    else:
                        raw_vchg = getattr(vq, "change_pct", None)
                        try:
                            vchg = float(raw_vchg) if raw_vchg is not None else None
                        except (TypeError, ValueError):
                            vchg = None
                        spot_chg = vchg if (vchg is not None and math.isfinite(vchg)) else chg
                    out.append(
                        replace(
                            base_q,
                            label_ru=spot_label,
                            price=spot_px,
                            change_pct=spot_chg,
                            source="spot",
                        )
                    )
                    continue
        out.append(base_q)
    return tuple(out)


@dataclass(frozen=True, slots=True)
class CalendarEvent:
    """Structured Russian/global market calendar event."""

    event_date: str  # YYYY-MM-DD
    time_msk: str  # HH:MM or ""
    category: str  # CBR, ROSSTAT, DIVIDEND, EXPIRATION, TAX, MACRO
    title_ru: str
    ticker: str = ""
    importance: str = "MEDIUM"  # HIGH, MEDIUM, LOW

    def to_dict(self) -> dict[str, str]:
        return {
            "event_date": self.event_date,
            "time_msk": self.time_msk,
            "category": self.category,
            "title_ru": self.title_ru,
            "ticker": self.ticker,
            "importance": self.importance,
        }


@dataclass(frozen=True, slots=True)
class MarketRegimeSnapshot:
    """Zero-token real-time snapshot of MOEX regime, global contour, and schedule."""

    captured_at: datetime
    session_phase: MoexSessionPhase
    equity_regime: EquityRegime
    fx_contour_regime: FxContourRegime
    imoex_change_pct: float | None = None
    rub_change_pct: float | None = None
    breadth_advancing_ratio: float | None = None
    avg_spread_bps: float | None = None
    commodity_impulses: dict[str, float] = field(default_factory=dict)
    calendar_flags: tuple[str, ...] = ()
    calendar_events: tuple[CalendarEvent, ...] = ()
    trading_guidance_ru: str = ""
    compact_badge_ru: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "captured_at": self.captured_at.isoformat(),
            "session_phase": self.session_phase.value,
            "equity_regime": self.equity_regime.value,
            "fx_contour_regime": self.fx_contour_regime.value,
            "imoex_change_pct": self.imoex_change_pct,
            "rub_change_pct": self.rub_change_pct,
            "breadth_advancing_ratio": self.breadth_advancing_ratio,
            "avg_spread_bps": self.avg_spread_bps,
            "commodity_impulses": dict(self.commodity_impulses),
            "calendar_flags": list(self.calendar_flags),
            "calendar_events": [e.to_dict() for e in self.calendar_events],
            "trading_guidance_ru": self.trading_guidance_ru,
            "compact_badge_ru": self.compact_badge_ru,
        }

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> MarketRegimeSnapshot:
        raw_events = data.get("calendar_events")
        events = (
            [
                CalendarEvent(
                    event_date=str(item.get("event_date") or ""),
                    time_msk=str(item.get("time_msk") or ""),
                    category=str(item.get("category") or "MACRO"),
                    title_ru=str(item.get("title_ru") or ""),
                    ticker=str(item.get("ticker") or ""),
                    importance=str(item.get("importance") or "MEDIUM"),
                )
                for item in raw_events
                if isinstance(item, dict)
            ]
            if isinstance(raw_events, list)
            else []
        )
        raw_impulses = data.get("commodity_impulses")
        impulses = (
            {str(k): float(v) for k, v in raw_impulses.items()}
            if isinstance(raw_impulses, dict)
            else {}
        )
        return cls(
            captured_at=datetime.fromisoformat(str(data["captured_at"])),
            session_phase=MoexSessionPhase(str(data["session_phase"])),
            equity_regime=EquityRegime(str(data["equity_regime"])),
            fx_contour_regime=FxContourRegime(str(data["fx_contour_regime"])),
            imoex_change_pct=(
                float(data["imoex_change_pct"])  # type: ignore[arg-type]
                if data.get("imoex_change_pct") is not None
                else None
            ),
            rub_change_pct=(
                float(data["rub_change_pct"])  # type: ignore[arg-type]
                if data.get("rub_change_pct") is not None
                else None
            ),
            breadth_advancing_ratio=(
                float(data["breadth_advancing_ratio"])  # type: ignore[arg-type]
                if data.get("breadth_advancing_ratio") is not None
                else None
            ),
            avg_spread_bps=(
                float(data["avg_spread_bps"])  # type: ignore[arg-type]
                if data.get("avg_spread_bps") is not None
                else None
            ),
            commodity_impulses=impulses,
            calendar_flags=tuple(str(x) for x in (data.get("calendar_flags") or ())),  # type: ignore[union-attr]
            calendar_events=tuple(events),
            trading_guidance_ru=str(data.get("trading_guidance_ru") or ""),
            compact_badge_ru=str(data.get("compact_badge_ru") or ""),
        )


MOEX_HOLIDAY_DATES: dict[date, str] = {}
for _y in (2026, 2027):
    MOEX_HOLIDAY_DATES.update(
        {
            date(_y, 1, 1): "Новый год — биржа MOEX закрыта",
            date(_y, 1, 2): "Новогодние каникулы — биржа MOEX закрыта",
            date(_y, 1, 7): "Рождество — биржа MOEX закрыта",
            date(_y, 2, 23): "День защитника Отечества — биржа MOEX закрыта",
            date(_y, 3, 8): "Международный женский день — биржа MOEX закрыта",
            date(_y, 5, 1): "Праздник Весны и Труда — биржа MOEX закрыта",
            date(_y, 5, 9): "День Победы — биржа MOEX закрыта",
            date(_y, 6, 12): "День России — биржа MOEX закрыта",
            date(_y, 11, 4): "День народного единства — биржа MOEX закрыта",
        }
    )

# Scheduled Bank of Russia Board of Directors key rate meetings (core dates).
# Supplemented dynamically when official announcements appear.
CBR_KEY_RATE_DATES: frozenset[date] = frozenset(
    {
        date(2026, 2, 13),
        date(2026, 3, 20),
        date(2026, 4, 24),
        date(2026, 6, 19),
        date(2026, 7, 24),
        date(2026, 9, 11),
        date(2026, 10, 23),
        date(2026, 12, 18),
        date(2027, 2, 12),
        date(2027, 3, 19),
        date(2027, 4, 23),
        date(2027, 6, 11),
        date(2027, 7, 23),
        date(2027, 9, 10),
        date(2027, 10, 22),
        date(2027, 12, 17),
    }
)

_PHASE_LABELS_RU: dict[MoexSessionPhase, str] = {
    MoexSessionPhase.MORNING_THIN: "Утренняя тонкая сессия",
    MoexSessionPhase.OPENING_AUCTION: "Аукцион открытия",
    MoexSessionPhase.MAIN_OPEN: "Открытие основной сессии",
    MoexSessionPhase.MAIN_ACTIVE: "Основная сессия",
    MoexSessionPhase.DAY_CLEARING: "Дневной клиринг",
    MoexSessionPhase.US_OPEN: "Открытие США",
    MoexSessionPhase.CLOSE_AUCTION: "Аукцион закрытия",
    MoexSessionPhase.EVENING_CLEARING: "Вечерний клиринг",
    MoexSessionPhase.EVENING_SESSION: "Вечерняя сессия",
    MoexSessionPhase.WEEKEND_THIN: "Выходная сессия MOEX (±3%)",
    MoexSessionPhase.CLOSED: "Биржа закрыта",
}

_EQUITY_LABELS_RU: dict[EquityRegime, str] = {
    EquityRegime.TREND_UP: "Тренд вверх",
    EquityRegime.TREND_DOWN: "Тренд вниз",
    EquityRegime.RANGE: "Боковик",
    EquityRegime.RISK_OFF_STRESS: "Стресс / risk-off",
    EquityRegime.THIN_SESSION: "Тонкий рынок",
}

_FX_LABELS_RU: dict[FxContourRegime, str] = {
    FxContourRegime.RUB_WEAKENING: "Рубль слабеет",
    FxContourRegime.RUB_STRENGTHENING: "Рубль укрепляется",
    FxContourRegime.FX_NEUTRAL: "Валюта нейтральна",
    FxContourRegime.FX_STRESS: "Валютный стресс",
}

_CALENDAR_FLAG_LABELS_RU: dict[str, str] = {
    "CBR_RATE_DAY": "День ставки ЦБ РФ (13:30 МСК)",
    "ROSSTAT_INFLATION_WED": "Росстат инфляция (19:00 МСК)",
    "EXPIRATION_WEEK": "Неделя квартальной экспирации",
    "TAX_PERIOD_25_28": "Налоговый период (поддержка рубля)",
    "DIVIDEND_CUTOFF_TODAY": "Сегодня дивидендные отсечки",
    "MOEX_HOLIDAY_DAY": "Официальный праздник — MOEX закрыта",
}


def is_moex_holiday(at: date | datetime | None = None) -> bool:
    """Return True if the given MSK date (or current MSK date) is an official MOEX non-trading holiday."""
    if at is None:
        day = datetime.now(tz=_MSK).date()
    elif isinstance(at, datetime):
        day = (at if at.tzinfo is not None else at.replace(tzinfo=UTC)).astimezone(_MSK).date()
    else:
        day = at
    return day in MOEX_HOLIDAY_DATES


def classify_moex_session_phase(at: datetime) -> MoexSessionPhase:
    """Return exact Moscow Exchange session phase for a timezone-aware timestamp."""
    if at.tzinfo is None or at.utcoffset() is None:
        raise ValueError("timestamp must be timezone-aware")
    local = at.astimezone(_MSK)
    if local.date() in MOEX_HOLIDAY_DATES:
        return MoexSessionPhase.CLOSED
    t = local.time()
    if local.weekday() >= 5:
        if time(9, 50) <= t < time(19, 0):
            return MoexSessionPhase.WEEKEND_THIN
        return MoexSessionPhase.CLOSED
    if time(7, 0) <= t < time(9, 50):
        return MoexSessionPhase.MORNING_THIN
    if time(9, 50) <= t < time(10, 0):
        return MoexSessionPhase.OPENING_AUCTION
    if time(10, 0) <= t < time(10, 30):
        return MoexSessionPhase.MAIN_OPEN
    if time(10, 30) <= t < time(14, 0):
        return MoexSessionPhase.MAIN_ACTIVE
    if time(14, 0) <= t < time(14, 5):
        return MoexSessionPhase.DAY_CLEARING
    if time(14, 5) <= t < time(16, 25):
        return MoexSessionPhase.MAIN_ACTIVE
    if time(16, 25) <= t < time(17, 15):
        return MoexSessionPhase.US_OPEN if is_us_market_trading_day(local) else MoexSessionPhase.MAIN_ACTIVE
    if time(17, 15) <= t < time(18, 40):
        return MoexSessionPhase.MAIN_ACTIVE
    if time(18, 40) <= t < time(18, 50):
        return MoexSessionPhase.CLOSE_AUCTION
    if time(18, 50) <= t < time(19, 5):
        return MoexSessionPhase.EVENING_CLEARING
    if time(19, 5) <= t < time(23, 50):
        return MoexSessionPhase.EVENING_SESSION
    return MoexSessionPhase.CLOSED


def _third_thursday(year: int, month: int) -> date:
    first = date(year, month, 1)
    offset = (3 - first.weekday()) % 7
    return date(year, month, 1 + offset + 14)


def detect_calendar_flags(
    at: datetime,
    *,
    has_dividend_cutoff_today: bool = False,
) -> tuple[str, ...]:
    """Derive deterministic Russian market calendar risk flags."""
    local_day = at.astimezone(_MSK).date()
    flags: list[str] = []
    is_holiday = local_day in MOEX_HOLIDAY_DATES
    if is_holiday:
        flags.append("MOEX_HOLIDAY_DAY")
    if local_day in CBR_KEY_RATE_DATES:
        flags.append("CBR_RATE_DAY")
    if not is_holiday and local_day.weekday() == 2:  # Wednesday
        flags.append("ROSSTAT_INFLATION_WED")
    if local_day.month in {3, 6, 9, 12}:
        exp_day = _third_thursday(local_day.year, local_day.month)
        delta_days = (exp_day - local_day).days
        if 0 <= delta_days <= 4:
            flags.append("EXPIRATION_WEEK")
    if not is_holiday and 24 <= local_day.day <= 28 and local_day.weekday() < 5:
        flags.append("TAX_PERIOD_25_28")
    if has_dividend_cutoff_today:
        flags.append("DIVIDEND_CUTOFF_TODAY")
    return tuple(flags)


def build_market_regime_snapshot(
    *,
    at: datetime,
    imoex_change_pct: float | None = None,
    rub_change_pct: float | None = None,
    breadth_advancing_ratio: float | None = None,
    avg_spread_bps: float | None = None,
    commodity_impulses: dict[str, float] | None = None,
    calendar_events: tuple[CalendarEvent, ...] = (),
    has_dividend_cutoff_today: bool = False,
) -> MarketRegimeSnapshot:
    """Deterministically classify equity, FX, session, and calendar regime."""
    phase = classify_moex_session_phase(at)
    flags = detect_calendar_flags(
        at, has_dividend_cutoff_today=has_dividend_cutoff_today
    )

    # Equity regime
    if phase in {
        MoexSessionPhase.MORNING_THIN,
        MoexSessionPhase.EVENING_SESSION,
        MoexSessionPhase.DAY_CLEARING,
        MoexSessionPhase.EVENING_CLEARING,
        MoexSessionPhase.OPENING_AUCTION,
        MoexSessionPhase.CLOSE_AUCTION,
        MoexSessionPhase.WEEKEND_THIN,
        MoexSessionPhase.CLOSED,
    }:
        equity = EquityRegime.THIN_SESSION
    elif (imoex_change_pct is not None and imoex_change_pct <= -1.8) or (
        avg_spread_bps is not None and avg_spread_bps >= 25.0
    ):
        equity = EquityRegime.RISK_OFF_STRESS
    elif imoex_change_pct is not None and imoex_change_pct >= 0.8 and (
        breadth_advancing_ratio is None or breadth_advancing_ratio >= 0.6
    ):
        equity = EquityRegime.TREND_UP
    elif imoex_change_pct is not None and imoex_change_pct <= -0.8 and (
        breadth_advancing_ratio is None or breadth_advancing_ratio <= 0.4
    ):
        equity = EquityRegime.TREND_DOWN
    else:
        equity = EquityRegime.RANGE

    # FX contour regime (positive rub_change_pct = USD/CNY rising vs RUB = RUB weakening)
    if rub_change_pct is not None and abs(rub_change_pct) >= 1.5:
        fx = FxContourRegime.FX_STRESS
    elif rub_change_pct is not None and rub_change_pct >= 0.45:
        fx = FxContourRegime.RUB_WEAKENING
    elif rub_change_pct is not None and rub_change_pct <= -0.45:
        fx = FxContourRegime.RUB_STRENGTHENING
    else:
        fx = FxContourRegime.FX_NEUTRAL

    guidance_parts: list[str] = []
    if phase == MoexSessionPhase.MORNING_THIN:
        guidance_parts.append(
            "Тонкая утренняя сессия: импульсы без объёма часто тестируют откат на открытии в 10:00 МСК."
        )
    elif phase == MoexSessionPhase.EVENING_SESSION:
        guidance_parts.append(
            "Вечерняя сессия: ликвидность ниже дневной, резкие выбросы без новостей чаще возвращаются к VWAP."
        )
    elif phase == MoexSessionPhase.WEEKEND_THIN:
        guidance_parts.append(
            "Торги выходного дня MOEX: тонкий розничный стакан и узкие планки ±3% — избегайте погони за импульсами у границ коридора."
        )
    elif phase == MoexSessionPhase.CLOSED:
        guidance_parts.append(
            "Биржа закрыта: разберите уровни PDH/PDL, кривые FORTS и настройте алерты."
        )
        if imoex_change_pct is not None and imoex_change_pct <= -0.8:
            guidance_parts.append(
                "Прошлая сессия закрылась под давлением — на открытии следите за реакцией на PDL."
            )
        elif imoex_change_pct is not None and imoex_change_pct >= 0.8:
            guidance_parts.append(
                "Прошлая сессия закрылась в плюсе — на открытии следите за удержанием выше PDH."
            )
    elif phase == MoexSessionPhase.US_OPEN:
        guidance_parts.append(
            "Окно открытия США: повышенный риск ложных выносов (Judas Swing) в металлах, нефти и газе."
        )
    elif equity == EquityRegime.RISK_OFF_STRESS:
        guidance_parts.append(
            "Повышенный стресс рынка: сокращайте плечо, приоритет сетапам от снятия ликвидности."
        )
    elif equity == EquityRegime.RANGE:
        guidance_parts.append(
            "Рынок в диапазоне: лучше работают возвраты от границ и ложные пробои, чем догоняющие импульсы."
        )
    elif equity in {EquityRegime.TREND_UP, EquityRegime.TREND_DOWN}:
        side = "вверх" if equity == EquityRegime.TREND_UP else "вниз"
        guidance_parts.append(
            f"Направленный день {side}: приоритет сигналам по тренду (полка импульса, FVG-ретест)."
        )

    if fx == FxContourRegime.RUB_WEAKENING:
        guidance_parts.append("Ослабление рубля поддерживает экспортёров и рублёвые фьючерсы на металлы.")
    elif fx == FxContourRegime.RUB_STRENGTHENING:
        guidance_parts.append("Укрепление рубля давит на экспортёров и GLDRUB.")
    elif fx == FxContourRegime.FX_STRESS:
        guidance_parts.append("Резкое движение валюты — проверяйте расхождение рублёвого и глобального контура.")

    for flag in flags:
        label = _CALENDAR_FLAG_LABELS_RU.get(flag)
        if label:
            guidance_parts.append(f"{label}.")

    phase_label = _PHASE_LABELS_RU[phase]
    eq_label = _EQUITY_LABELS_RU[equity]
    fx_label = _FX_LABELS_RU[fx]
    compact_bits = [eq_label, phase_label]
    if fx != FxContourRegime.FX_NEUTRAL:
        compact_bits.append(fx_label)
    if flags:
        compact_bits.append(_CALENDAR_FLAG_LABELS_RU[flags[0]].split(" (")[0])

    return MarketRegimeSnapshot(
        captured_at=at,
        session_phase=phase,
        equity_regime=equity,
        fx_contour_regime=fx,
        imoex_change_pct=imoex_change_pct,
        rub_change_pct=rub_change_pct,
        breadth_advancing_ratio=breadth_advancing_ratio,
        avg_spread_bps=avg_spread_bps,
        commodity_impulses=dict(commodity_impulses or {}),
        calendar_flags=flags,
        calendar_events=calendar_events,
        trading_guidance_ru=" ".join(guidance_parts).strip(),
        compact_badge_ru=" · ".join(compact_bits),
    )


def _fmt_pct_2(val: float) -> str:
    """Format signed percentage without negative zero."""
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def format_market_compass_html(
    snapshot: MarketRegimeSnapshot,
    *,
    global_quotes: tuple[GlobalQuote, ...] = (),
) -> str:
    """Format a crisp, zero-token Telegram HTML /market compass message."""
    lines = [
        "<b>🧭 Компас рынка · MOEX</b>",
        f"• <b>Режим:</b> {_EQUITY_LABELS_RU[snapshot.equity_regime]} ({_PHASE_LABELS_RU[snapshot.session_phase]})",
        f"• <b>Валютный контур:</b> {_FX_LABELS_RU[snapshot.fx_contour_regime]}",
    ]
    if snapshot.imoex_change_pct is not None:
        lines.append(f"• <b>IMOEX:</b> {_fmt_pct_2(snapshot.imoex_change_pct)}")
    if snapshot.rub_change_pct is not None:
        lines.append(f"• <b>USD/CNY к рублю:</b> {_fmt_pct_2(snapshot.rub_change_pct)}")
    if snapshot.breadth_advancing_ratio is not None:
        lines.append(f"• <b>Ширина рынка (рост):</b> {snapshot.breadth_advancing_ratio * 100:.0f}%")
    if global_quotes:
        lines.append("")
        lines.append("<b>Глобальный фон:</b>")
        for q in global_quotes[:8]:
            if q.change_pct is not None and not q.market_closed:
                chg = f" ({_fmt_pct_2(q.change_pct)})"
            elif q.market_closed:
                chg = " · <i>закрыт</i>"
            else:
                chg = ""
            lines.append(f"• {html.escape(q.label_ru)}: <code>{q.price:.2f}</code>{chg}")
    if snapshot.calendar_events:
        lines.append("")
        lines.append("<b>Календарь:</b>")
        for ev in snapshot.calendar_events[:5]:
            t_prefix = f"{ev.time_msk} МСК — " if ev.time_msk else ""
            lines.append(f"• {html.escape(t_prefix + ev.title_ru)}")
    if snapshot.trading_guidance_ru:
        lines.append("")
        lines.append(f"<i>{html.escape(snapshot.trading_guidance_ru)}</i>")
    return "\n".join(lines)
