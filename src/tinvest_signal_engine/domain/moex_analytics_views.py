"""Pure domain calculators for MOEX perpetual/futures basis (/basis) and dual-class pairs (/pairs)."""

from __future__ import annotations

import html
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.futures_expiration import (
    is_expired_quarterly_forts_contract,
)

if TYPE_CHECKING:
    from collections.abc import Mapping


@dataclass(frozen=True, slots=True)
class BasisRow:
    label: str
    front_ticker: str
    front_price: float
    ref_ticker: str
    ref_price: float
    basis_bps: float
    note: str = ""


@dataclass(frozen=True, slots=True)
class PairSpreadRow:
    pair_label: str
    common_ticker: str
    common_price: float
    pref_ticker: str
    pref_price: float
    ratio: float
    common_chg_pct: float
    pref_chg_pct: float
    divergence_bps: float


def _fmt_pct_2(val: float) -> str:
    """Format signed percentage without negative zero."""
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def _fmt_bps(val: float) -> str:
    """Format signed basis points without negative zero."""
    return "0 б.п." if abs(val) < 0.5 else f"{val:+.0f} б.п."


def _find_exact(prices: Mapping[str, Mapping[str, float]], ticker: str) -> tuple[str, Mapping[str, float]] | None:
    t = ticker.upper()
    for key in (t, f"{t}_TQBR", f"{t}_SPBFUT"):
        rec = prices.get(key)
        if rec and float(rec.get("last") or 0.0) > 0:
            return key.split("_")[0], rec
    return None


def _resolve_expiry_sort_key(ticker: str, *, ref_day: date) -> tuple[int, int] | None:
    sym = ticker.upper().split("_", 1)[0]
    if len(sym) != 4:
        return None
    m_code, y_char = sym[2], sym[3]
    if m_code not in _MONTH_CODE_ORDER or not y_char.isdigit():
        return None
    decade = (ref_day.year // 10) * 10
    digit = int(y_char)
    year = min(
        (decade - 10 + digit, decade + digit, decade + 10 + digit),
        key=lambda y: abs(y - ref_day.year),
    )
    if m_code in ("H", "M", "U", "Z") and year < ref_day.year - 1:
        year += 10
    return (year, _MONTH_CODE_ORDER[m_code])


def _find_prefix(
    prices: Mapping[str, Mapping[str, float]],
    prefix: str,
    *,
    today: date | None = None,
) -> tuple[str, Mapping[str, float]] | None:
    ref_day = today or (datetime.now(tz=UTC) + timedelta(hours=3)).date()
    p = prefix.upper()
    matches: list[tuple[tuple[int, int], str, Mapping[str, float]]] = []
    for k, rec in prices.items():
        ku = k.upper()
        if not ku.endswith("_SPBFUT"):
            continue
        ticker = ku.split("_")[0]
        if not ticker.startswith(p) or len(ticker) != 4:
            continue
        if float((rec or {}).get("last") or 0.0) <= 0:
            continue
        if is_expired_quarterly_forts_contract(k, today=ref_day):
            continue
        sort_key = _resolve_expiry_sort_key(ticker, ref_day=ref_day) or (9999, 99)
        matches.append((sort_key, k, rec))
    if not matches:
        return None
    matches.sort(key=lambda item: (item[0], item[1]))
    _, k, rec = matches[0]
    return k.split("_")[0], rec


def compute_basis_rows(
    prices: Mapping[str, Mapping[str, float]],
    *,
    today: date | None = None,
) -> list[BasisRow]:
    """Compute live basis between MOEX perpetual/futures and underlying spot/front contracts."""
    ref_day = today or (datetime.now(tz=UTC) + timedelta(hours=3)).date()
    rows: list[BasisRow] = []

    # Exact perp vs spot or perp vs front quarterly
    specs: tuple[tuple[str, str, str, float], ...] = (
        ("Сбер (фьюч vs акция)", "SR", "SBER", 100.0),
        ("Газпром (фьюч vs акция)", "GZ", "GAZP", 100.0),
        ("Лукойл (фьюч vs акция)", "LK", "LKOH", 10.0),
        ("Роснефть (фьюч vs акция)", "RN", "ROSN", 100.0),
        ("Норникель (фьюч vs акция)", "GK", "GMKN", 10.0),
        ("USD/RUB (Si vs CNY*)", "SI", "CR", 1000.0),
        ("Сбер вечный (SBERF)", "SBERF", "SBER", 1.0),
        ("Газпром вечный (GAZPF)", "GAZPF", "GAZP", 1.0),
    )
    for label, f_spec, r_spec, multiplier in specs:
        front = _find_exact(prices, f_spec) or (_find_prefix(prices, f_spec, today=ref_day) if len(f_spec) == 2 else None)
        ref = _find_exact(prices, r_spec) or (_find_prefix(prices, r_spec, today=ref_day) if len(r_spec) == 2 else None)
        if front is None or ref is None:
            continue
        ft, f_rec = front
        rt, r_rec = ref
        if ft == rt:
            continue
        f_px = float(f_rec["last"])
        r_px = float(r_rec["last"])
        if f_px <= 0 or r_px <= 0:
            continue
        if f_spec == "SI" and r_spec == "CR":
            # Compare intraday move divergence instead of raw FX level
            f_chg = float(f_rec.get("change_pct") or 0.0)
            r_chg = float(r_rec.get("change_pct") or 0.0)
            rows.append(
                BasisRow(
                    label="Валютный спред Si vs CR (Δ%)",
                    front_ticker=ft,
                    front_price=f_px,
                    ref_ticker=rt,
                    ref_price=r_px,
                    basis_bps=(f_chg - r_chg) * 100.0,
                    note=f"Si {_fmt_pct_2(f_chg)} / CR {_fmt_pct_2(r_chg)}",
                )
            )
            continue
        # Normalize contract size heuristically so basis stays meaningful
        norm_ref = r_px * multiplier
        ratio = f_px / norm_ref if norm_ref > 0 else 1.0
        if not (0.7 <= ratio <= 1.35):
            # Fallback to intraday move divergence if lot multiplier differs on a contract
            f_chg = float(f_rec.get("change_pct") or 0.0)
            r_chg = float(r_rec.get("change_pct") or 0.0)
            rows.append(
                BasisRow(
                    label=f"{label} (Δ%)",
                    front_ticker=ft,
                    front_price=f_px,
                    ref_ticker=rt,
                    ref_price=r_px,
                    basis_bps=(f_chg - r_chg) * 100.0,
                    note="внутридн. спред",
                )
            )
        else:
            bps = ((f_px - norm_ref) / norm_ref) * 10_000.0
            rows.append(
                BasisRow(
                    label=label,
                    front_ticker=ft,
                    front_price=f_px,
                    ref_ticker=rt,
                    ref_price=r_px,
                    basis_bps=bps,
                    note="контанго" if bps > 0 else "бэквордация",
                )
            )

    # Quarterly FORTS calendar carry spreads (chronological expiry order)
    calendar_specs: tuple[tuple[str, str], ...] = (
        ("USD/RUB (календ. кэри)", "SI"),
        ("Юань CNY (календ. кэри)", "CR"),
        ("Индекс IMOEX (календ.)", "MX"),
        ("Золото ₽ (календ. кэри)", "GL"),
        ("Нефть Brent (календ.)", "BM"),
        ("Газ NG (календ.)", "NG"),
    )
    for label, root in calendar_specs:
        contracts = _sorted_futures_contracts(prices, root, today=ref_day)
        if len(contracts) < 2:
            continue
        front_t, front_px = contracts[0]
        next_t, next_px = contracts[1]
        if front_px <= 0 or next_px <= 0:
            continue
        ratio = next_px / front_px
        if not (0.8 <= ratio <= 1.25):
            continue
        bps = ((next_px - front_px) / front_px) * 10_000.0
        rows.append(
            BasisRow(
                label=label,
                front_ticker=next_t,
                front_price=next_px,
                ref_ticker=front_t,
                ref_price=front_px,
                basis_bps=bps,
                note="контанго · кэри" if bps >= 0 else "бэквордация",
            )
        )
    return rows


_MONTH_CODE_ORDER: dict[str, int] = {
    "F": 1, "G": 2, "H": 3, "J": 4, "K": 5, "M": 6,
    "N": 7, "Q": 8, "U": 9, "V": 10, "X": 11, "Z": 12,
}


def _sorted_futures_contracts(
    prices: Mapping[str, Mapping[str, float]],
    root: str,
    *,
    today: date | None = None,
) -> list[tuple[str, float]]:
    """Return active SPBFUT contracts for a 2-letter root sorted by expiry."""
    ref_day = today or (datetime.now(tz=UTC) + timedelta(hours=3)).date()
    rp = root.upper()
    found: list[tuple[tuple[int, int], str, float]] = []
    for key, rec in prices.items():
        ku = key.upper()
        if "_SPBFUT" not in ku:
            continue
        ticker = ku.split("_", 1)[0]
        if len(ticker) != 4 or not ticker.startswith(rp):
            continue
        if is_expired_quarterly_forts_contract(key, today=ref_day):
            continue
        sort_key = _resolve_expiry_sort_key(ticker, ref_day=ref_day)
        if sort_key is None:
            continue
        last_px = float((rec or {}).get("last") or 0.0)
        if last_px <= 0:
            continue
        found.append((sort_key, ticker, last_px))
    found.sort(key=lambda item: (item[0], item[1]))
    return [(ticker, px) for _, ticker, px in found]


def format_basis_command_html(prices: Mapping[str, Mapping[str, float]]) -> str:
    rows = compute_basis_rows(prices)
    lines = ["<b>Базис фьючерсов MOEX (/basis)</b>"]
    if not rows:
        lines.append("• Нет активных пар спот/фьючерс в кэше; попробуйте через минуту.")
        return "\n".join(lines)
    for r in rows:
        flag = " ⚡" if abs(r.basis_bps) >= 80 else ""
        note = f" ({html.escape(r.note)})" if r.note else ""
        lines.append(
            f"• <b>{html.escape(r.front_ticker)}</b> vs <code>{html.escape(r.ref_ticker)}</code>: "
            f"<b>{_fmt_bps(r.basis_bps)}</b>{flag}{note}"
        )
    lines.append("\n⚡ отмечены расхождения ≥ 80 б.п. — возможный арбитраж или перекос позиции.")
    return "\n".join(lines)


_DUAL_CLASS_PAIRS: tuple[tuple[str, str, str], ...] = (
    ("Сбербанк", "SBER", "SBERP"),
    ("Татнефть", "TATN", "TATNP"),
    ("Сургутнефтегаз", "SNGS", "SNGSP"),
    ("Мечел", "MTLR", "MTLRP"),
    ("Ростелеком", "RTKM", "RTKMP"),
)


def compute_dual_class_pairs(prices: Mapping[str, Mapping[str, float]]) -> list[PairSpreadRow]:
    rows: list[PairSpreadRow] = []
    for label, c_t, p_t in _DUAL_CLASS_PAIRS:
        c = _find_exact(prices, c_t)
        p = _find_exact(prices, p_t)
        if c is None or p is None:
            continue
        c_px = float(c[1]["last"])
        p_px = float(p[1]["last"])
        if c_px <= 0 or p_px <= 0:
            continue
        c_chg = float(c[1].get("change_pct") or 0.0)
        p_chg = float(p[1].get("change_pct") or 0.0)
        rows.append(
            PairSpreadRow(
                pair_label=label,
                common_ticker=c_t,
                common_price=c_px,
                pref_ticker=p_t,
                pref_price=p_px,
                ratio=c_px / p_px,
                common_chg_pct=c_chg,
                pref_chg_pct=p_chg,
                divergence_bps=(c_chg - p_chg) * 100.0,
            )
        )
    return rows


def format_pairs_command_html(prices: Mapping[str, Mapping[str, float]]) -> str:
    rows = compute_dual_class_pairs(prices)
    lines = ["<b>Спреды обычка / преф (/pairs)</b>"]
    if not rows:
        lines.append("• Пары обычка/преф пока не загружены в кэш.")
        return "\n".join(lines)
    for r in rows:
        flag = " ⚡" if abs(r.divergence_bps) >= 40 else ""
        lines.append(
            f"• <b>{r.common_ticker}/{r.pref_ticker}</b>: коэф. <code>{r.ratio:.4f}</code> · "
            f"Δ {_fmt_bps(r.divergence_bps)}{flag}\n"
            f"  {r.common_ticker} <code>{r.common_price:g}</code> ({_fmt_pct_2(r.common_chg_pct)}) · "
            f"{r.pref_ticker} <code>{r.pref_price:g}</code> ({_fmt_pct_2(r.pref_chg_pct)})"
        )
    lines.append("\n⚡ расхождение ≥ 40 б.п. за сессию — потенциальный парный возврат к среднему.")
    return "\n".join(lines)
