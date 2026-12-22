"""Pure domain models, classification, and Telegram HTML cards for INTRADAY vs SWING horizons."""

from __future__ import annotations

import html
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.number_format import signed_float

if TYPE_CHECKING:
    from collections.abc import Mapping


class SignalHorizon(StrEnum):
    """Explicit trading horizon separating fast intraday impulses from multi-day swings."""

    INTRADAY = "INTRADAY"
    SWING = "SWING"


SWING_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "swing_volatility_squeeze_breakout_long",
        "swing_volatility_squeeze_breakout_short",
        "swing_daily_sfp_reversal_long",
        "swing_daily_sfp_reversal_short",
        "swing_pullback_trend_continuation_long",
        "swing_pullback_trend_continuation_short",
        "swing_positioning_crowding_reversal_long",
        "swing_positioning_crowding_reversal_short",
        "swing_relative_value_parity_long",
        "swing_relative_value_parity_short",
    }
)

SWING_SIGNAL_LABELS_RU: dict[str, str] = {
    "swing_volatility_squeeze_breakout_long": "Сжатие волатильности → пробой вверх",
    "swing_volatility_squeeze_breakout_short": "Сжатие волатильности → пробой вниз",
    "swing_daily_sfp_reversal_long": "Ложный пробой 1D минимума (SFP лонг)",
    "swing_daily_sfp_reversal_short": "Ложный пробой 1D максимума (SFP шорт)",
    "swing_pullback_trend_continuation_long": "Откат к EMA20 по тренду вверх",
    "swing_pullback_trend_continuation_short": "Откат к EMA20 по тренду вниз",
    "swing_positioning_crowding_reversal_long": "Разворот против перевеса шортов толпы",
    "swing_positioning_crowding_reversal_short": "Разворот против перевеса лонгов толпы",
    "swing_relative_value_parity_long": "Догон / схождение спреда (лонг)",
    "swing_relative_value_parity_short": "Перекупленность / схождение спреда (шорт)",
}


def classify_signal_horizon(signal_type: str) -> SignalHorizon:
    """Return SWING for multi-day swing strategies, INTRADAY otherwise."""
    return SignalHorizon.SWING if (signal_type or "").strip().lower() in SWING_SIGNAL_TYPES else SignalHorizon.INTRADAY


def canonical_swing_root(ticker: str) -> str:
    """Normalize contract or share ticker to its canonical root for cross-horizon synergy lookup."""
    clean = (ticker or "").upper().strip().split("_", maxsplit=1)[0]
    if not clean:
        return ""
    if len(clean) == 4 and clean[2] in "FGHJKMNQUVXZ" and clean[3].isdigit():
        return clean[:2]
    return clean


@dataclass(frozen=True, slots=True)
class SwingCandidate:
    """Multi-day swing setup candidate targeting >= 2% move (1–7 trading days)."""

    ticker: str
    instrument_id: str
    signal_type: str
    direction: str  # "long" | "short"
    entry_low: float
    entry_high: float
    entry_mid: float
    stop_price: float
    tp1_price: float
    tp2_price: float
    daily_atr_pct: float
    potential_pct: float
    risk_reward: float
    confluence_score: int
    confluence_reasons_ru: tuple[str, ...]
    carry_note_ru: str
    holding_window_ru: str
    detected_at: datetime
    horizon: SignalHorizon = SignalHorizon.SWING

    def to_dict(self) -> dict[str, object]:
        return {
            "ticker": self.ticker,
            "instrument_id": self.instrument_id,
            "signal_type": self.signal_type,
            "direction": self.direction,
            "entry_low": round(self.entry_low, 6),
            "entry_high": round(self.entry_high, 6),
            "entry_mid": round(self.entry_mid, 6),
            "stop_price": round(self.stop_price, 6),
            "tp1_price": round(self.tp1_price, 6),
            "tp2_price": round(self.tp2_price, 6),
            "daily_atr_pct": round(self.daily_atr_pct, 2),
            "potential_pct": round(self.potential_pct, 2),
            "risk_reward": round(self.risk_reward, 2),
            "confluence_score": self.confluence_score,
            "confluence_reasons_ru": list(self.confluence_reasons_ru),
            "carry_note_ru": self.carry_note_ru,
            "holding_window_ru": self.holding_window_ru,
            "detected_at": self.detected_at.isoformat(),
            "horizon": self.horizon.value,
        }


@dataclass(frozen=True, slots=True)
class ActiveSwingState:
    """Compact active swing state cached in Redis for Intraday↔Swing synergy badges."""

    ticker: str
    root: str
    signal_type: str
    direction: str  # "long" | "short"
    entry_mid: float
    stop_price: float
    tp1_price: float
    tp2_price: float
    potential_pct: float
    confluence_score: int
    opened_at: datetime
    message_id: int | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "ticker": self.ticker,
            "root": self.root,
            "signal_type": self.signal_type,
            "direction": self.direction,
            "entry_mid": round(self.entry_mid, 6),
            "stop_price": round(self.stop_price, 6),
            "tp1_price": round(self.tp1_price, 6),
            "tp2_price": round(self.tp2_price, 6),
            "potential_pct": round(self.potential_pct, 2),
            "confluence_score": self.confluence_score,
            "opened_at": self.opened_at.isoformat(),
            "message_id": self.message_id,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> ActiveSwingState:
        raw_mid = data.get("message_id")
        opened_raw = str(data.get("opened_at") or "")
        opened = datetime.fromisoformat(opened_raw) if opened_raw else datetime.now(tz=UTC)
        if opened.tzinfo is None:
            opened = opened.replace(tzinfo=UTC)
        return cls(
            ticker=str(data.get("ticker") or ""),
            root=str(data.get("root") or canonical_swing_root(str(data.get("ticker") or ""))),
            signal_type=str(data.get("signal_type") or ""),
            direction=str(data.get("direction") or "long"),
            entry_mid=float(data.get("entry_mid") or 0.0),  # type: ignore[arg-type]
            stop_price=float(data.get("stop_price") or 0.0),  # type: ignore[arg-type]
            tp1_price=float(data.get("tp1_price") or 0.0),  # type: ignore[arg-type]
            tp2_price=float(data.get("tp2_price") or 0.0),  # type: ignore[arg-type]
            potential_pct=float(data.get("potential_pct") or 0.0),  # type: ignore[arg-type]
            confluence_score=int(data.get("confluence_score") or 0),  # type: ignore[arg-type]
            opened_at=opened,
            message_id=int(raw_mid) if raw_mid is not None else None,  # type: ignore[arg-type]
        )


def compute_swing_confluence_score(
    *,
    has_structure: bool,
    has_volume_confirm: bool,
    positioning_aligned: bool,
    global_parity_aligned: bool,
    clean_calendar: bool,
) -> int:
    """Count independent confirmations (0..5) for a SWING setup."""
    return sum(
        (
            1 if has_structure else 0,
            1 if has_volume_confirm else 0,
            1 if positioning_aligned else 0,
            1 if global_parity_aligned else 0,
            1 if clean_calendar else 0,
        )
    )


def format_intraday_swing_alignment_badge(
    intraday_direction: str,
    active_swing: ActiveSwingState | None,
) -> str:
    """Format single-line Intraday↔Swing synergy hint without coupling lifecycles."""
    if active_swing is None:
        return ""
    dir_norm = (intraday_direction or "").strip().lower()
    if dir_norm not in {"long", "short"}:
        return ""
    sw_ru = "ЛОНГ" if active_swing.direction == "long" else "ШОРТ"
    if dir_norm == active_swing.direction:
        return f"🧭 В сторону старшего свинга ({sw_ru}, TP2 +{active_swing.potential_pct:.1f}%)"
    return f"⚠️ Против старшего свинга ({sw_ru}) — только короткий откат"


def format_swing_signal_html(
    cand: SwingCandidate,
    *,
    llm_context_ru: str = "",
) -> str:
    """Render an unmistakably distinct multi-day SWING Telegram HTML card."""
    dir_ru = "ЛОНГ" if cand.direction == "long" else "ШОРТ"
    label_ru = SWING_SIGNAL_LABELS_RU.get(cand.signal_type, cand.signal_type)
    sign = 1.0 if cand.direction == "long" else -1.0
    base = cand.entry_mid if cand.entry_mid > 0 else 1.0
    tp1_pct = ((cand.tp1_price - base) / base) * 100.0 * sign
    tp2_pct = ((cand.tp2_price - base) / base) * 100.0 * sign
    stop_pct = ((cand.stop_price - base) / base) * 100.0 * sign

    lines = [
        f"<b>🧭 СВИНГ · {html.escape(cand.ticker)} · {dir_ru} · {html.escape(cand.holding_window_ru)}</b>",
        f"• <b>Сетап:</b> {html.escape(label_ru)} · <b>Конфлюэнс:</b> {cand.confluence_score}/5",
        (
            f"• <b>Зона входа:</b> <code>{cand.entry_low:g}–{cand.entry_high:g}</code> "
            f"(ориентир <code>{cand.entry_mid:g}</code>)"
        ),
        (
            f"• <b>TP1 (безубыток):</b> <code>{cand.tp1_price:g}</code> ({signed_float(tp1_pct, 1)}%) "
            f"· <b>TP2:</b> <code>{cand.tp2_price:g}</code> ({signed_float(tp2_pct, 1)}%)"
        ),
        (
            f"• <b>Стоп (1D ATR):</b> <code>{cand.stop_price:g}</code> ({signed_float(stop_pct, 1)}%) "
            f"· <b>R:R:</b> 1:{cand.risk_reward:.1f}"
        ),
    ]
    if cand.confluence_reasons_ru:
        drivers = "; ".join(html.escape(r) for r in cand.confluence_reasons_ru[:4])
        lines.append(f"• <b>Драйверы:</b> {drivers}")
    if cand.carry_note_ru:
        lines.append(f"• <b>Перенос (carry):</b> {html.escape(cand.carry_note_ru)}")
    if llm_context_ru.strip():
        lines.append(f"• <b>Контекст:</b> {html.escape(llm_context_ru.strip())}")
    return "\n".join(lines)
