"""Pure domain detector for Perpetual Basis & Calendar Spread carry anomalies (/carry)."""

from __future__ import annotations

import html
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.futures_expiration import (
    _MONTH_ORDER,
    _QUARTER_CODE_TO_MONTH,
    is_expired_quarterly_forts_contract,
    third_thursday,
)
from tinvest_signal_engine.domain.number_format import signed_float

if TYPE_CHECKING:
    from collections.abc import Sequence

_PERP_TO_FRONT_ROOTS: tuple[tuple[str, tuple[str, ...], str], ...] = (
    ("USDRUBF", ("SI",), "USDRUBF vs Si"),
    ("CNYRUBF", ("CR",), "CNYRUBF vs CR"),
    ("IMOEXF", ("MX",), "IMOEXF vs MX"),
    ("GLDRUBF", ("GD", "GL"), "GLDRUBF vs Gold"),
)
_CALENDAR_ROOTS: tuple[str, ...] = ("SI", "CR", "MX", "GD", "SV", "BR", "NG", "SR", "GZ", "LK")
_FINANCIAL_ROOTS: frozenset[str] = frozenset({"SI", "CR", "MX", "SR", "GZ", "LK"})


@dataclass(frozen=True, slots=True)
class CarryAnomaly:
    kind: str  # "PERP_BASIS" | "CALENDAR_SPREAD"
    pair_label: str
    near_ticker: str
    far_ticker: str
    spread_pct: float
    annualized_pct: float | None
    days_between: int | None
    verdict_ru: str
    severity: str  # "HIGH" | "MEDIUM"

    def to_dict(self) -> dict[str, object]:
        return {
            "kind": self.kind,
            "pair_label": self.pair_label,
            "near_ticker": self.near_ticker,
            "far_ticker": self.far_ticker,
            "spread_pct": round(self.spread_pct, 3),
            "annualized_pct": round(self.annualized_pct, 2) if self.annualized_pct is not None else None,
            "days_between": self.days_between,
            "verdict_ru": self.verdict_ru,
            "severity": self.severity,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> CarryAnomaly:
        ann = data.get("annualized_pct")
        db = data.get("days_between")
        return cls(
            kind=str(data.get("kind") or "CALENDAR_SPREAD"),
            pair_label=str(data.get("pair_label") or ""),
            near_ticker=str(data.get("near_ticker") or ""),
            far_ticker=str(data.get("far_ticker") or ""),
            spread_pct=float(data.get("spread_pct") or 0.0),  # type: ignore[arg-type]
            annualized_pct=float(ann) if ann is not None else None,  # type: ignore[arg-type]
            days_between=int(db) if db is not None else None,  # type: ignore[arg-type]
            verdict_ru=str(data.get("verdict_ru") or ""),
            severity=str(data.get("severity") or "MEDIUM"),
        )


def _contract_expiry_date(sym: str, *, ref_day: date) -> date | None:
    clean = sym.upper().split("_", maxsplit=1)[0].strip()
    if len(clean) != 4 or clean[2] not in _MONTH_ORDER or not clean[3].isdigit():
        return None
    decade = (ref_day.year // 10) * 10
    digit = int(clean[3])
    year = min(
        (decade - 10 + digit, decade + digit, decade + 10 + digit),
        key=lambda y: abs(y - ref_day.year),
    )
    if clean[2] in _QUARTER_CODE_TO_MONTH and year < ref_day.year - 1:
        year += 10
    month = _MONTH_ORDER[clean[2]]
    if clean[2] in _QUARTER_CODE_TO_MONTH:
        return third_thursday(year, month)
    return date(year, month, 1)


def detect_carry_anomalies(
    moex_prices: Mapping[str, Mapping[str, float]],
    *,
    today_msk: date | None = None,
    rich_contango_apr_pct: float = 24.0,
    perp_spread_threshold_pct: float = 0.8,
) -> tuple[CarryAnomaly, ...]:
    """Scan perpetual vs quarterly futures and near/far FORTS chains for carry/basis dislocations."""
    ref_day = today_msk or datetime.now(tz=UTC).date()
    clean_px: dict[str, float] = {}
    for raw_k, rec in (moex_prices or {}).items():
        if not isinstance(rec, Mapping):
            continue
        sym = str(raw_k).upper().split("_", maxsplit=1)[0]
        px = float(rec.get("last") or 0.0)
        if px <= 0:
            continue
        if is_expired_quarterly_forts_contract(sym, today=ref_day):
            continue
        clean_px[sym] = px

    anomalies: list[CarryAnomaly] = []

    # 1) Perpetual vs front quarterly futures
    for perp_sym, roots, label in _PERP_TO_FRONT_ROOTS:
        p_px = clean_px.get(perp_sym)
        if not p_px:
            continue
        cands: list[tuple[date, str, float]] = []
        for sym, px in clean_px.items():
            if len(sym) == 4 and sym[:2] in roots and sym[2] in _MONTH_ORDER and sym[3].isdigit():
                exp = _contract_expiry_date(sym, ref_day=ref_day)
                if exp is not None and exp >= ref_day:
                    cands.append((exp, sym, px))
        if not cands:
            continue
        cands.sort(key=lambda x: x[0])
        exp, q_sym, q_px = cands[0]
        spread_pct = ((q_px - p_px) / p_px) * 100.0
        days = max(1, (exp - ref_day).days)
        ann = spread_pct * (365.0 / days)
        if abs(spread_pct) >= perp_spread_threshold_pct or ann >= rich_contango_apr_pct:
            sev = "HIGH" if abs(spread_pct) >= perp_spread_threshold_pct * 1.5 or ann >= 30.0 else "MEDIUM"
            verdict = (
                f"Премия срочного {q_sym} к вечному {perp_sym} ({signed_float(ann, 1)}% годовых)"
                if spread_pct >= 0
                else f"Дисконт срочного {q_sym} к вечному {perp_sym} (бэквордация {signed_float(ann, 1)}%)"
            )
            anomalies.append(
                CarryAnomaly(
                    kind="PERP_BASIS",
                    pair_label=label,
                    near_ticker=perp_sym,
                    far_ticker=q_sym,
                    spread_pct=round(spread_pct, 3),
                    annualized_pct=round(ann, 2),
                    days_between=days,
                    verdict_ru=verdict,
                    severity=sev,
                )
            )

    # 2) Calendar spreads (near vs far quarterly contracts)
    for root in _CALENDAR_ROOTS:
        chain: list[tuple[date, str, float]] = []
        for sym, px in clean_px.items():
            if len(sym) == 4 and sym[:2] == root and sym[2] in _MONTH_ORDER and sym[3].isdigit():
                exp = _contract_expiry_date(sym, ref_day=ref_day)
                if exp is not None and exp >= ref_day:
                    chain.append((exp, sym, px))
        if len(chain) < 2:
            continue
        chain.sort(key=lambda x: x[0])
        exp1, near_sym, near_px = chain[0]
        exp2, far_sym, far_px = chain[1]
        days = (exp2 - exp1).days
        if days < 15:
            continue
        spread_pct = ((far_px - near_px) / near_px) * 100.0
        ann = spread_pct * (365.0 / days)
        if ann >= rich_contango_apr_pct or (root in _FINANCIAL_ROOTS and ann <= 0.0):
            sev = "HIGH" if ann >= 30.0 or ann <= -5.0 else "MEDIUM"
            verdict = (
                f"Перегретое контанго ({signed_float(ann, 1)}% год.) — интересен календарный кэри/шорт дальнего"
                if ann > 0
                else f"Бэквордация фин. фьючерса ({signed_float(ann, 1)}% год.) — аномалия ставки/дефицит"
            )
            anomalies.append(
                CarryAnomaly(
                    kind="CALENDAR_SPREAD",
                    pair_label=f"{near_sym} / {far_sym}",
                    near_ticker=near_sym,
                    far_ticker=far_sym,
                    spread_pct=round(spread_pct, 3),
                    annualized_pct=round(ann, 2),
                    days_between=days,
                    verdict_ru=verdict,
                    severity=sev,
                )
            )

    anomalies.sort(
        key=lambda a: (1 if a.severity == "HIGH" else 0, abs(a.annualized_pct or 0.0), abs(a.spread_pct)),
        reverse=True,
    )
    return tuple(anomalies[:12])


def format_carry_anomalies_html(anomalies: Sequence[CarryAnomaly]) -> str:
    """Render concise Russian Telegram HTML view for /carry."""
    if not anomalies:
        return (
            "<b>⚖️ Радар аномалий базиса и кэри (/carry)</b>\n"
            "• Сейчас вечные фьючерсы и календарные спреды FORTS торгуются в нормальном диапазоне."
        )
    lines = [
        "<b>⚖️ Радар аномалий базиса и кэри (/carry)</b>",
        "<i>Перекосы вечных фьючерсов и календарных спредов FORTS:</i>",
        "",
    ]
    for a in anomalies:
        icon = "🔴" if a.severity == "HIGH" else "🟡"
        ann_txt = f"{signed_float(a.annualized_pct, 1)}% год." if a.annualized_pct is not None else "—"
        days_txt = f" ({a.days_between} дн.)" if a.days_between else ""
        lines.append(
            f"{icon} <b>{html.escape(a.pair_label)}</b>: спред <b>{signed_float(a.spread_pct, 2)}%</b> · "
            f"<b>{ann_txt}</b>{days_txt}\n"
            f"  <i>{html.escape(a.verdict_ru)}</i>"
        )
    return "\n".join(lines)
