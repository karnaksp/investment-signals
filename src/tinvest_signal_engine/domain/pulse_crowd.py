"""Pure domain analyzer for T-Bank Pulse retail crowd sentiment vs MOEX price flow."""

from __future__ import annotations

import html
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.number_format import signed_float
from tinvest_signal_engine.domain.text_utils import format_score_bar_html

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

_BULL_WORDS: tuple[str, ...] = (
    "ракет",
    "лонг",
    "докупил",
    "летим",
    "туземун",
    "иксы",
    "выкуп",
    "рост",
    "пробой вверх",
    "беру",
    "покупаю",
    "держать",
    "вверх",
)
_BEAR_WORDS: tuple[str, ...] = (
    "шорт",
    "слив",
    "крах",
    "обвал",
    "падаем",
    "дно",
    "льют",
    "продал",
    "банкрот",
    "убыток",
    "вниз",
    "раздач",
    "коррекц",
)
_PROMO_NOISE: tuple[str, ...] = (
    "квизи",
    "erid:",
    "#реклама",
    "на правах рекламы",
    "промокод",
    "розыгрыш",
)


@dataclass(frozen=True, slots=True)
class PulseCrowdSnapshot:
    """Aggregated retail crowd euphoria and posting velocity for a single MOEX ticker."""

    ticker: str
    posts_1h: int
    posts_24h: int
    velocity_ratio: float
    euphoria_score: int  # 0..100 (50 = neutral)
    bull_hits: int
    bear_hits: int
    divergence_signal: str  # CONTRARIAN_SHORT | CONTRARIAN_LONG | CROWD_HEATED | NEUTRAL
    summary_ru: str
    captured_at: str

    def to_dict(self) -> dict[str, object]:
        return {
            "ticker": self.ticker,
            "posts_1h": self.posts_1h,
            "posts_24h": self.posts_24h,
            "velocity_ratio": round(self.velocity_ratio, 2),
            "euphoria_score": self.euphoria_score,
            "bull_hits": self.bull_hits,
            "bear_hits": self.bear_hits,
            "divergence_signal": self.divergence_signal,
            "summary_ru": self.summary_ru,
            "captured_at": self.captured_at,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> PulseCrowdSnapshot:
        return cls(
            ticker=str(data.get("ticker") or "").upper(),
            posts_1h=int(data.get("posts_1h") or 0),  # type: ignore[arg-type]
            posts_24h=int(data.get("posts_24h") or 0),  # type: ignore[arg-type]
            velocity_ratio=float(data.get("velocity_ratio") or 0.0),  # type: ignore[arg-type]
            euphoria_score=int(data.get("euphoria_score") or 50),  # type: ignore[arg-type]
            bull_hits=int(data.get("bull_hits") or 0),  # type: ignore[arg-type]
            bear_hits=int(data.get("bear_hits") or 0),  # type: ignore[arg-type]
            divergence_signal=str(data.get("divergence_signal") or "NEUTRAL"),
            summary_ru=str(data.get("summary_ru") or ""),
            captured_at=str(data.get("captured_at") or ""),
        )


def score_pulse_crowd_posts(
    ticker: str,
    texts_with_timestamps: Sequence[tuple[str, datetime]],
    *,
    price_change_pct: float | None = None,
    now: datetime | None = None,
) -> PulseCrowdSnapshot:
    """Compute retail euphoria score, posting velocity, and contrarian divergence badge."""
    clean_ticker = (ticker or "").upper().split("_", maxsplit=1)[0].strip()
    ref_now = (
        datetime.now(tz=UTC)
        if now is None
        else (now.replace(tzinfo=UTC) if now.tzinfo is None else now.astimezone(UTC))
    )
    posts_1h = 0
    posts_24h = 0
    bull_hits = 0
    bear_hits = 0

    for raw_text, raw_ts in texts_with_timestamps:
        low = (raw_text or "").lower()
        if not low.strip() or any(nk in low for nk in _PROMO_NOISE):
            continue
        ts_utc = raw_ts.replace(tzinfo=UTC) if raw_ts.tzinfo is None else raw_ts.astimezone(UTC)
        age_sec = (ref_now - ts_utc).total_seconds()
        if age_sec < -300:
            continue
        if age_sec <= 86_400:
            posts_24h += 1
            if age_sec <= 3600:
                posts_1h += 1
            bull_hits += sum(1 for w in _BULL_WORDS if w in low)
            bear_hits += sum(1 for w in _BEAR_WORDS if w in low)

    total_hits = bull_hits + bear_hits
    if total_hits > 0:
        # Smooth toward 50 on tiny samples so 1 hit doesn't produce 100/0.
        raw_score = 50.0 + ((bull_hits - bear_hits) / (total_hits + 2.0)) * 50.0
        euphoria = max(0, min(100, round(raw_score)))
    else:
        euphoria = 50

    baseline_per_hour = max(1.0, posts_24h / 24.0)
    velocity = posts_1h / baseline_per_hour
    px_chg = float(price_change_pct) if price_change_pct is not None else None

    if euphoria >= 72 and px_chg is not None and px_chg <= -0.35:
        div = "CONTRARIAN_SHORT"
        summary = f"Толпа в эйфории ({euphoria}/100), но цена {signed_float(px_chg, 2)}% — разгрузка против Пульса"
    elif euphoria <= 28 and px_chg is not None and px_chg >= 0.35:
        div = "CONTRARIAN_LONG"
        summary = f"Толпа в панике ({euphoria}/100), но цена {signed_float(px_chg, 2)}% — выкуп против Пульса"
    elif velocity >= 2.5:
        div = "CROWD_HEATED"
        summary = f"Ажиотаж в Пульсе: активность {velocity:.1f}x от средней ({posts_1h} постов/ч)"
    elif euphoria >= 68:
        div = "NEUTRAL"
        summary = f"Повышенный оптимизм ({euphoria}/100)"
    elif euphoria <= 32:
        div = "NEUTRAL"
        summary = f"Повышенный пессимизм ({euphoria}/100)"
    else:
        div = "NEUTRAL"
        summary = f"Нейтральный фон ({euphoria}/100)"

    return PulseCrowdSnapshot(
        ticker=clean_ticker,
        posts_1h=posts_1h,
        posts_24h=posts_24h,
        velocity_ratio=round(velocity, 2),
        euphoria_score=euphoria,
        bull_hits=bull_hits,
        bear_hits=bear_hits,
        divergence_signal=div,
        summary_ru=summary,
        captured_at=ref_now.isoformat(),
    )


def format_crowd_signal_badge(snapshot: PulseCrowdSnapshot | None) -> str:
    """Return a concise Telegram card badge when Pulse crowd strongly diverges from price."""
    if snapshot is None:
        return ""
    if snapshot.divergence_signal == "CONTRARIAN_SHORT":
        return f"🔥 Толпа Пульса в эйфории ({snapshot.euphoria_score}/100) против цены — контртренд ШОРТ"
    if snapshot.divergence_signal == "CONTRARIAN_LONG":
        return f"🥶 Толпа Пульса в панике ({snapshot.euphoria_score}/100) против цены — контртренд ЛОНГ"
    return ""


def format_pulse_crowd_html(
    snapshots: Sequence[PulseCrowdSnapshot],
    *,
    ticker_filter: str = "",
) -> str:
    """Render concise Russian Telegram HTML view for /crowd [TICKER]."""
    clean_filter = (ticker_filter or "").upper().split("_", maxsplit=1)[0].strip()
    rows = [s for s in snapshots if not clean_filter or s.ticker == clean_filter]
    if not rows:
        target = f" по {html.escape(clean_filter)}" if clean_filter else ""
        return (
            f"<b>🌡 Толпа Т-Пульса vs Стакан (/crowd)</b>\n"
            f"• Данных{target} пока нет — опрос обновляется каждые 10 минут."
        )
    ordered = sorted(
        rows,
        key=lambda s: (
            2 if s.divergence_signal in {"CONTRARIAN_SHORT", "CONTRARIAN_LONG"} else (1 if s.divergence_signal == "CROWD_HEATED" else 0),
            abs(s.euphoria_score - 50),
            s.velocity_ratio,
        ),
        reverse=True,
    )
    lines = [
        "<b>🌡 Толпа Т-Пульса vs Стакан (/crowd)</b>",
        "<i>Шкала эйфории: 0 (паника) — 50 (нейтрально) — 100 (эйфория)</i>",
        "",
    ]
    for s in ordered[:12]:
        icon = (
            "🔴"
            if s.divergence_signal == "CONTRARIAN_SHORT"
            else ("🟢" if s.divergence_signal == "CONTRARIAN_LONG" else ("🔥" if s.divergence_signal == "CROWD_HEATED" else "•"))
        )
        lines.append(
            f"{icon} <b>{html.escape(s.ticker)}</b> {format_score_bar_html(s.euphoria_score, width=8)} "
            f"<b>{s.euphoria_score}/100</b> (+{s.bull_hits}/−{s.bear_hits}, {s.posts_1h} п./ч, {s.velocity_ratio:.1f}x)\n"
            f"  <i>{html.escape(s.summary_ru)}</i>"
        )
    return "\n".join(lines)
