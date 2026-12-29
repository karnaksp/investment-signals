"""MOEX OFZ & corporate bond YTM (gross & post-13%-NDFL) calculator (0 LLM tokens)."""

from __future__ import annotations

import math
from dataclasses import dataclass

from tinvest_signal_engine.domain.cbr_benchmark import compute_cbr_benchmark


@dataclass(frozen=True, slots=True)
class BondYieldResult:
    face_value_rub: float
    price_pct: float
    clean_price_rub: float
    annual_coupon_rub: float
    coupons_per_year: int
    years_to_maturity: float
    current_yield_pct: float
    ytm_gross_pct: float
    ytm_net_pct: float
    total_coupons_rub: float
    capital_gain_rub: float
    total_net_profit_rub: float


def _solve_effective_ytm(clean_price: float, cash_flows: list[tuple[float, float]]) -> float:
    """Solve sum(cf / (1 + r)**t) - clean_price = 0 via 70-step bisection."""
    def _npv(rate: float) -> float:
        return sum(cf / ((1.0 + rate) ** t) for t, cf in cash_flows) - clean_price

    lo, hi = -0.80, 5.0
    f_lo = _npv(lo)
    f_hi = _npv(hi)
    if f_lo < 0:
        return lo
    if f_hi > 0:
        return hi
    for _ in range(70):
        mid = 0.5 * (lo + hi)
        if _npv(mid) > 0:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)


def compute_bond_yield(
    price_pct: float,
    annual_coupon_rub: float,
    years_to_maturity: float,
    *,
    coupons_per_year: int = 2,
    face_value_rub: float = 1000.0,
) -> BondYieldResult:
    """Compute effective annual YTM (gross and after 13% NDFL) for a fixed-coupon bond."""
    if not (1.0 <= price_pct <= 250.0):
        raise ValueError("Цена облигации в % от номинала должна быть от 1 до 250.")
    if not math.isfinite(annual_coupon_rub) or annual_coupon_rub < 0.0:
        raise ValueError("Годовой купон не может быть отрицательным.")
    if not (0.05 <= years_to_maturity <= 50.0):
        raise ValueError("Срок до погашения должен быть от 0.05 до 50 лет.")
    if not (1 <= coupons_per_year <= 12):
        raise ValueError("Число купонов в год должно быть от 1 до 12.")
    if not math.isfinite(face_value_rub) or face_value_rub <= 0:
        raise ValueError("Номинал должен быть больше нуля.")

    clean_price = face_value_rub * (price_pct / 100.0)
    current_yield_pct = (annual_coupon_rub / clean_price) * 100.0 if clean_price > 0 else 0.0

    dt = 1.0 / coupons_per_year
    coupon_cf = annual_coupon_rub / coupons_per_year
    times: list[float] = []
    t = years_to_maturity
    while t > 1e-6:
        times.append(t)
        t -= dt
    times.reverse()

    capital_gain = face_value_rub - clean_price
    redemption_tax = 0.13 * max(0.0, capital_gain)

    gross_cfs: list[tuple[float, float]] = []
    net_cfs: list[tuple[float, float]] = []
    for idx, pay_t in enumerate(times):
        is_last = idx == len(times) - 1
        gross_val = coupon_cf + (face_value_rub if is_last else 0.0)
        net_val = coupon_cf * 0.87 + ((face_value_rub - redemption_tax) if is_last else 0.0)
        gross_cfs.append((pay_t, gross_val))
        net_cfs.append((pay_t, net_val))

    ytm_gross_pct = _solve_effective_ytm(clean_price, gross_cfs) * 100.0
    ytm_net_pct = _solve_effective_ytm(clean_price, net_cfs) * 100.0

    total_coupons = coupon_cf * len(times)
    total_net_profit = total_coupons * 0.87 + capital_gain - redemption_tax

    return BondYieldResult(
        face_value_rub=face_value_rub,
        price_pct=price_pct,
        clean_price_rub=clean_price,
        annual_coupon_rub=annual_coupon_rub,
        coupons_per_year=coupons_per_year,
        years_to_maturity=years_to_maturity,
        current_yield_pct=current_yield_pct,
        ytm_gross_pct=ytm_gross_pct,
        ytm_net_pct=ytm_net_pct,
        total_coupons_rub=total_coupons,
        capital_gain_rub=capital_gain,
        total_net_profit_rub=total_net_profit,
    )


def _fmt_rub(value: float) -> str:
    if abs(value) < 0.005:
        return "0.00 ₽"
    sign = "+" if value > 0 else ""
    return f"{sign}{value:,.2f}".replace(",", " ") + " ₽"


def format_bond_usage_html() -> str:
    return (
        "<b>🏦 Калькулятор доходности облигаций / ОФЗ (YTM)</b>\n"
        "• Пример: <code>/bond 72.5 75 5</code> (цена %, годовой купон ₽, лет)\n"
        "• Купон в %: <code>/bond 98 18% 3 4</code> (купон %, лет, выплат/год)\n"
        "<i>Расчёт на номинал 1 000 ₽, по умолчанию 2 купона в год.</i>"
    )


def format_bond_yield_html(
    res: BondYieldResult,
    *,
    lqdt_net_pct: float | None = None,
) -> str:
    bench = compute_cbr_benchmark().mmf_net_annual_pct if lqdt_net_pct is None else float(lqdt_net_pct)
    alpha = res.ytm_net_pct - bench
    alpha_str = "0.00 п.п." if abs(alpha) < 0.005 else f"{alpha:+.2f} п.п."
    return (
        "<b>Доходность облигации / ОФЗ</b>\n"
        f"• <b>Цена:</b> <code>{res.price_pct:.2f}%</code> ({res.clean_price_rub:,.2f}".replace(",", " ")
        + f" ₽ от {res.face_value_rub:,.0f}".replace(",", " ") + " ₽)\n"
        f"• <b>Годовой купон:</b> <code>{res.annual_coupon_rub:.2f} ₽</code> ({res.coupons_per_year}×/год)\n"
        f"• <b>Срок до погашения:</b> <code>{res.years_to_maturity:.2f} г.</code>\n"
        f"• <b>Текущая купонная дох.:</b> <code>{res.current_yield_pct:.2f}%</code>\n"
        f"• <b>Эффективная YTM (до НДФЛ):</b> <b>{res.ytm_gross_pct:.2f}%</b>\n"
        f"• <b>Чистая YTM (после 13%):</b> <b>{res.ytm_net_pct:.2f}%</b>\n"
        f"• <b>К LQDT ({bench:.2f}% чистыми):</b> <b>{alpha_str}</b>\n\n"
        "<b>Денежный итог на 1 бумагу:</b>\n"
        f"• Все купоны (до НДФЛ): <code>{res.total_coupons_rub:,.2f}".replace(",", " ") + " ₽</code>\n"
        f"• Разница к номиналу: <code>{_fmt_rub(res.capital_gain_rub)}</code>\n"
        f"• <b>Чистая прибыль:</b> <b>{_fmt_rub(res.total_net_profit_rub)}</b>\n"
        "<i>Без учёта НКД и комиссий брокера; учтён налог 13% на купон и дисконт.</i>"
    )
