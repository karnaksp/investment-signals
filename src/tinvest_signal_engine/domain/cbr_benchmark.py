"""CBR key rate & money-market fund (LQDT/TMON) benchmark calculator (0 LLM tokens)."""

from __future__ import annotations

from dataclasses import dataclass

DEFAULT_CBR_KEY_RATE_PCT: float = 14.0
MMF_SPREAD_BELOW_KEY_PCT: float = 0.5


@dataclass(frozen=True, slots=True)
class CbrBenchmarkResult:
    key_rate_pct: float
    mmf_gross_pct: float
    mmf_net_annual_pct: float
    mmf_net_monthly_pct: float
    daily_rub_per_1m: float
    monthly_rub_per_1m: float
    equity_hurdle_annual_pct: float
    equity_hurdle_monthly_pct: float
    target_yield_pct: float | None
    target_net_pct: float | None
    alpha_vs_mmf_pct: float | None


def compute_cbr_benchmark(
    key_rate_pct: float = DEFAULT_CBR_KEY_RATE_PCT,
    *,
    target_yield_pct: float | None = None,
) -> CbrBenchmarkResult:
    """Compute Russian money-market benchmark and equity risk-premium hurdle."""
    if not (0.5 <= key_rate_pct <= 50.0):
        raise ValueError("Ключевая ставка ЦБ РФ должна быть от 0.5% до 50%.")
    if target_yield_pct is not None and not (-99.0 <= target_yield_pct <= 500.0):
        raise ValueError("Целевая доходность идеи должна быть от -99% до 500% годовых.")

    mmf_gross = max(0.0, key_rate_pct - MMF_SPREAD_BELOW_KEY_PCT)
    mmf_net_annual = mmf_gross * 0.87
    mmf_net_monthly = ((1.0 + mmf_net_annual / 100.0) ** (1.0 / 12.0) - 1.0) * 100.0
    daily_rub = 1_000_000.0 * ((1.0 + mmf_net_annual / 100.0) ** (1.0 / 365.0) - 1.0)
    monthly_rub = 1_000_000.0 * (mmf_net_monthly / 100.0)

    equity_hurdle_annual = mmf_gross + 5.0
    equity_hurdle_monthly = ((1.0 + equity_hurdle_annual / 100.0) ** (1.0 / 12.0) - 1.0) * 100.0

    target_net: float | None = None
    alpha: float | None = None
    if target_yield_pct is not None:
        target_net = target_yield_pct * 0.87 if target_yield_pct > 0 else target_yield_pct
        alpha = target_net - mmf_net_annual

    return CbrBenchmarkResult(
        key_rate_pct=key_rate_pct,
        mmf_gross_pct=mmf_gross,
        mmf_net_annual_pct=mmf_net_annual,
        mmf_net_monthly_pct=mmf_net_monthly,
        daily_rub_per_1m=daily_rub,
        monthly_rub_per_1m=monthly_rub,
        equity_hurdle_annual_pct=equity_hurdle_annual,
        equity_hurdle_monthly_pct=equity_hurdle_monthly,
        target_yield_pct=target_yield_pct,
        target_net_pct=target_net,
        alpha_vs_mmf_pct=alpha,
    )


def _fmt_rub(val: float) -> str:
    return f"{val:,.0f}".replace(",", " ") + " ₽"


def _fmt_pp(val: float) -> str:
    """Format percentage-point delta without negative zero."""
    return "0.00 п.п." if abs(val) < 0.005 else f"{val:+.2f} п.п."


def format_cbr_usage_html() -> str:
    return (
        "<b>🏛 Ориентир КС ЦБ и фонды ликвидности (LQDT / TMON)</b>\n"
        "• По умолчанию (14%): <code>/cbr</code>\n"
        "• Своя ставка: <code>/cbr 15</code>\n"
        "• Сравнение с идеей: <code>/cbr 14 20</code> (ставка, ожидаемая доходность % годовых)"
    )


def format_cbr_benchmark_html(res: CbrBenchmarkResult) -> str:
    lines = [
        f"<b>Ориентир КС ЦБ РФ · {res.key_rate_pct:.2f}%</b>",
        f"• <b>LQDT / TMON (до налога):</b> <code>{res.mmf_gross_pct:.2f}%</code> годовых",
        f"• <b>После НДФЛ 13%:</b> <b>{res.mmf_net_annual_pct:.2f}%</b> годовых ({res.mmf_net_monthly_pct:.2f}%/мес.)",
        f"• <b>На 1 000 000 ₽ кэша:</b> <code>~{_fmt_rub(res.daily_rub_per_1m)}/день</code> · <code>~{_fmt_rub(res.monthly_rub_per_1m)}/мес.</code>",
        f"• <b>Порог для акций (+5% премия):</b> <b>{res.equity_hurdle_annual_pct:.2f}%</b>/год ({res.equity_hurdle_monthly_pct:.2f}%/мес.)",
    ]
    if res.target_yield_pct is not None and res.target_net_pct is not None and res.alpha_vs_mmf_pct is not None:
        verdict = (
            "✅ Идея обгоняет безрисковый кэш"
            if res.alpha_vs_mmf_pct > 0
            else "⚠️ Идея уступает фонду ликвидности после налога"
        )
        lines.extend(
            [
                "",
                f"<b>Сравнение с идеей ({res.target_yield_pct:.2f}% до НДФЛ):</b>",
                f"• Чистая доходность: <code>{res.target_net_pct:.2f}%</code> · Альфа к LQDT: <b>{_fmt_pp(res.alpha_vs_mmf_pct)}</b>",
                f"• {verdict}",
            ]
        )
    return "\n".join(lines)
