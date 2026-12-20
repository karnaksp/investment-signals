"""MOEX FORTS futures term-structure curve analyzer (contango / backwardation / carry)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, UTC
import html
import re

from tinvest_signal_engine.domain.cbr_benchmark import DEFAULT_CBR_KEY_RATE_PCT
from tinvest_signal_engine.domain.futures_expiration import (
    is_expired_quarterly_forts_contract,
    third_thursday,
)
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

ROOT_NAMES_RU: dict[str, str] = {
    "SI": "USD/RUB (Si)",
    "CR": "CNY/RUB (CR)",
    "EU": "EUR/RUB (Eu)",
    "MX": "Индекс MOEX (MX)",
    "RI": "Индекс РТС (RI)",
    "GD": "Золото (GD)",
    "GL": "Золото в рублях (GL)",
    "SV": "Серебро (SV)",
    "PT": "Платина (PT)",
    "PD": "Палладий (PD)",
    "BM": "Нефть Brent (BM)",
    "BR": "Нефть Brent (BR)",
    "NG": "Природный газ (NG)",
    "SR": "Сбер (SR)",
    "GZ": "Газпром (GZ)",
    "LK": "Лукойл (LK)",
    "NA": "Nasdaq (NA)",
    "W4": "Пшеница (W4)",
}

ROOT_ALIASES: dict[str, str] = {
    "USD": "SI",
    "CNY": "CR",
    "EUR": "EU",
    "BRENT": "BM",
    "OIL": "BM",
    "GOLD": "GD",
    "GLD": "GL",
    "GAS": "NG",
    "MOEX": "MX",
    "RTS": "RI",
    "SBER": "SR",
    "GAZP": "GZ",
    "LKOH": "LK",
    "WHEAT": "W4",
}

MONTH_CODE_TO_NUM: dict[str, int] = {
    "F": 1, "G": 2, "H": 3, "J": 4, "K": 5, "M": 6,
    "N": 7, "Q": 8, "U": 9, "V": 10, "X": 11, "Z": 12,
}
_MONTH_SHORT_RU: dict[int, str] = {
    1: "янв", 2: "фев", 3: "мар", 4: "апр", 5: "май", 6: "июн",
    7: "июл", 8: "авг", 9: "сен", 10: "окт", 11: "ноя", 12: "дек",
}
_CONTRACT_RE = re.compile(r"^([A-Z][A-Z0-9])([FGHJKMNQUVXZ])([0-9])$")
_QUARTERLY_LETTERS = frozenset({"H", "M", "U", "Z"})
_MONTHLY_ROOTS = frozenset({"BM", "BR", "NG", "W4"})
_FX_ROOTS = frozenset({"SI", "CR", "EU"})
_EQUITY_ROOTS = frozenset({"MX", "RI", "SR", "GZ", "LK", "NA"})
_CBR_BENCHMARK_ROOTS: frozenset[str] = frozenset(
    {"SI", "CR", "EU", "MX", "RI", "SR", "GZ", "LK", "GL"}
)


@dataclass(frozen=True, slots=True)
class FuturesCurvePoint:
    contract: str
    expiry_date: date
    expiry_label: str
    price: float
    days_to_expiry: int
    step_spread_pct: float | None = None


@dataclass(frozen=True, slots=True)
class FuturesCurveData:
    root: str
    title_ru: str
    points: tuple[FuturesCurvePoint, ...]
    front_to_next_pct: float
    total_curve_pct: float
    implied_annual_carry_pct: float
    structure_label_ru: str
    interpretation_ru: str
    session_label: str = "MOEX"
    updated_label: str = ""


def parse_forts_contract(key: str, *, ref_date: date | None = None) -> tuple[str, str, date] | None:
    """Parse a Redis market key into (root, contract_code, expiry_date), rejecting equities."""
    raw = (key or "").upper().strip()
    is_spbfut = raw.endswith("_SPBFUT")
    base = raw.split("_")[0]
    m = _CONTRACT_RE.match(base)
    if not m:
        return None
    root, month_code, digit_str = m.group(1), m.group(2), m.group(3)
    if not is_spbfut and root not in ROOT_NAMES_RU:
        return None
    month = MONTH_CODE_TO_NUM[month_code]
    today = ref_date or (datetime.now(tz=UTC) + timedelta(hours=3)).date()
    year = 2020 + int(digit_str)
    while year < today.year - 1:
        year += 10
    if month_code in _QUARTERLY_LETTERS and root not in _MONTHLY_ROOTS:
        exp = third_thursday(year, month)
    else:
        exp = date(year, month, 28)
    return root, base, exp


_CURVE_ROOT_FALLBACKS: dict[str, str] = {"BR": "BM", "BM": "BR"}


def normalize_curve_root(raw_root: str) -> str:
    clean = (raw_root or "").upper().strip()
    return ROOT_ALIASES.get(clean, clean)


def resolve_futures_curve(
    curves: Sequence[FuturesCurveData],
    raw_root: str,
) -> FuturesCurveData | None:
    """Find the best matching curve for ``raw_root``, with BR <-> BM Brent fallback."""
    target = normalize_curve_root(raw_root)
    if not target:
        return None
    for curve in curves:
        if curve.root == target:
            return curve
    fb = _CURVE_ROOT_FALLBACKS.get(target)
    if fb:
        for curve in curves:
            if curve.root == fb:
                return curve
    return None


def format_carry_vs_cbr_ru(
    implied_annual_carry_pct: float,
    *,
    key_rate_pct: float = DEFAULT_CBR_KEY_RATE_PCT,
) -> str:
    """Format FORTS implied annual carry spread vs CBR key rate in percentage points (п.п.)."""
    diff = implied_annual_carry_pct - key_rate_pct
    sign = "" if abs(diff) < 0.05 else ("+" if diff > 0 else "")
    val = 0.0 if abs(diff) < 0.05 else diff
    return f"к КС ЦБ {key_rate_pct:.1f}%: {sign}{val:.1f} п.п."


def format_carry_vs_cbr_detail_ru(
    implied_annual_carry_pct: float,
    *,
    key_rate_pct: float = DEFAULT_CBR_KEY_RATE_PCT,
) -> str:
    """Concise non-truncating carry vs CBR key-rate subtitle for /curve KPI card."""
    base = format_carry_vs_cbr_ru(implied_annual_carry_pct, key_rate_pct=key_rate_pct)
    diff = implied_annual_carry_pct - key_rate_pct
    if abs(diff) < 0.05:
        return f"{base} · вровень со ставкой"
    if diff > 0:
        return f"{base} · выше ставки ЦБ"
    return f"{base} · ниже ставки ЦБ"


def is_cbr_benchmark_curve_root(root: str) -> bool:
    """Return True for RUB-funded FORTS curves comparable to the CBR key rate."""
    return (root or "").upper().strip() in _CBR_BENCHMARK_ROOTS


def format_curve_carry_kpi_ru(
    root: str,
    implied_annual_carry_pct: float,
    *,
    interpretation_ru: str = "",
    key_rate_pct: float = DEFAULT_CBR_KEY_RATE_PCT,
) -> tuple[str, str]:
    """Return domain-accurate (KPI label, subtitle) for the right /curve KPI card."""
    if is_cbr_benchmark_curve_root(root):
        return (
            "Вменённая ставка кэри",
            format_carry_vs_cbr_detail_ru(implied_annual_carry_pct, key_rate_pct=key_rate_pct),
        )
    return (
        "Годовой наклон кривой",
        interpretation_ru.strip() or "Товарная / валютная кривая",
    )


def _interpret_curve(root: str, total_pct: float) -> tuple[str, str]:
    if total_pct > 0.35:
        structure = "Контанго"
        if root in _FX_ROOTS:
            note = "В дальние сроки заложена ставка кэри"
        elif root in _EQUITY_ROOTS:
            note = "Фондирование выше дивидендных гэпов"
        else:
            note = "Дальние поставки дороже спота (кэри)"
    elif total_pct < -0.35:
        structure = "Бэквордация"
        if root in _FX_ROOTS:
            note = "Повышенный спрос на ближнюю валюту"
        elif root in _EQUITY_ROOTS:
            note = "Рынок закладывает дивидендные гэпы"
        else:
            note = "Ближний контракт дороже (дефицит/сезон)"
    else:
        structure = "Плоская кривая"
        note = "Нейтральная структура без перекоса"
    return structure, note


def build_futures_curves(
    moex_prices: dict[str, object],
    *,
    today: date | None = None,
    session_label: str = "MOEX",
    updated_label: str = "",
) -> list[FuturesCurveData]:
    """Build term-structure curves for all MOEX FORTS roots with >= 2 live maturities."""
    ref_day = today or (datetime.now(tz=UTC) + timedelta(hours=3)).date()
    grouped: dict[str, dict[str, tuple[date, float]]] = {}
    for key, payload in (moex_prices or {}).items():
        if not isinstance(payload, dict):
            continue
        if is_expired_quarterly_forts_contract(str(key), today=ref_day):
            continue
        parsed = parse_forts_contract(str(key), ref_date=ref_day)
        if parsed is None:
            continue
        raw_last = payload.get("last")
        try:
            price = float(raw_last)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            continue
        if price <= 0:
            continue
        root, contract, exp = parsed
        grouped.setdefault(root, {})[contract] = (exp, price)

    curves: list[FuturesCurveData] = []
    for root, contracts in sorted(grouped.items()):
        if len(contracts) < 2:
            continue
        ordered = sorted(contracts.items(), key=lambda kv: kv[1][0])
        pts: list[FuturesCurvePoint] = []
        prev_px: float | None = None
        for contract, (exp, px) in ordered:
            step_pct = ((px - prev_px) / prev_px) * 100.0 if prev_px and prev_px > 0 else None
            exp_lbl = f"{_MONTH_SHORT_RU[exp.month]} {str(exp.year)[-2:]}"
            pts.append(
                FuturesCurvePoint(
                    contract=contract,
                    expiry_date=exp,
                    expiry_label=exp_lbl,
                    price=px,
                    days_to_expiry=max(0, (exp - ref_day).days),
                    step_spread_pct=step_pct,
                )
            )
            prev_px = px

        p0, p1, pn = pts[0], pts[1], pts[-1]
        front_next_pct = ((p1.price - p0.price) / p0.price) * 100.0
        total_pct = ((pn.price - p0.price) / p0.price) * 100.0
        delta_days = (p1.expiry_date - p0.expiry_date).days
        ref_end = p1 if delta_days >= 15 else pn
        span_days = max(15, (ref_end.expiry_date - p0.expiry_date).days)
        carry_ann = ((ref_end.price / p0.price) - 1.0) * (365.0 / span_days) * 100.0

        structure, note = _interpret_curve(root, total_pct)
        curves.append(
            FuturesCurveData(
                root=root,
                title_ru=ROOT_NAMES_RU.get(root, f"Фьючерс {root}"),
                points=tuple(pts),
                front_to_next_pct=front_next_pct,
                total_curve_pct=total_pct,
                implied_annual_carry_pct=carry_ann,
                structure_label_ru=structure,
                interpretation_ru=note,
                session_label=session_label,
                updated_label=updated_label,
            )
        )
    return curves


def _fmt_pct_1(val: float) -> str:
    return "0.0%" if abs(val) < 0.05 else f"{val:+.1f}%"


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def format_futures_curves_overview_html(curves: Sequence[FuturesCurveData]) -> str:
    """Format a compact overview of live MOEX FORTS term structures."""
    header = "<b>📈 Кривые фьючерсов MOEX FORTS</b>"
    if not curves:
        return f"{header}\n• Недостаточно активных контрактов для построения кривых."
    lines = [header]
    for c in curves[:12]:
        icon = "🟢" if c.structure_label_ru == "Контанго" else ("🔴" if c.structure_label_ru == "Бэквордация" else "⚪")
        lines.append(
            f"{icon} <b>{html.escape(c.root)}</b> ({html.escape(c.title_ru.split('(')[0].strip())}): "
            f"{c.points[0].contract}→{c.points[-1].contract} · "
            f"<code>{_fmt_pct_2(c.total_curve_pct)}</code> · "
            f"кэри <code>{_fmt_pct_1(c.implied_annual_carry_pct)}</code>/г."
        )
    lines.append("")
    lines.append("<i>График кривой:</i> <code>/curve CR</code> · <code>/curve SI</code> · <code>/curve MX</code> · <code>/curve BM</code>")
    return "\n".join(lines)
