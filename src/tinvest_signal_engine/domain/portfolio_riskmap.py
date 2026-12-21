"""Pure domain hidden macro-factor risk map, leverage, margin carry & shock tester (/riskmap)."""

from __future__ import annotations

import html
from dataclasses import dataclass
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.number_format import signed_float

if TYPE_CHECKING:
    from collections.abc import Mapping

    from tinvest_signal_engine.domain.broker_portfolio import BrokerPortfolioSnapshot
    from tinvest_signal_engine.domain.trader_profile import TraderProfile


@dataclass(frozen=True, slots=True)
class FactorProfile:
    bucket: str
    fx_rub_beta: float  # impact when RUB strengthens by +1% (negative for exporters)
    oil_beta: float  # impact when Brent moves +1%
    gold_beta: float  # impact when Gold moves +1%
    rate_beta: float  # impact when CBR key rate rises +100bp


# Calibrated factor buckets for Russian MOEX/FORTS universe (0 LLM tokens).
_FACTOR_BUCKETS: dict[str, FactorProfile] = {
    "Нефть и слабый рубль": FactorProfile("Нефть и слабый рубль", -0.65, 0.72, 0.05, -0.35),
    "Золото и металлы": FactorProfile("Золото и металлы", -0.70, 0.15, 0.85, -0.30),
    "Внутренний цикл / КС ЦБ": FactorProfile("Внутренний цикл / КС ЦБ", 0.15, 0.10, 0.0, -0.95),
    "IT и рост": FactorProfile("IT и рост", 0.10, 0.05, 0.0, -1.10),
    "Валюта и облигации": FactorProfile("Валюта и облигации", -0.95, 0.0, 0.0, -0.40),
}

_TICKER_BUCKET_MAP: dict[str, str] = {
    "LKOH": "Нефть и слабый рубль",
    "ROSN": "Нефть и слабый рубль",
    "NVTK": "Нефть и слабый рубль",
    "GAZP": "Нефть и слабый рубль",
    "TATN": "Нефть и слабый рубль",
    "TATNP": "Нефть и слабый рубль",
    "SNGS": "Нефть и слабый рубль",
    "SNGSP": "Нефть и слабый рубль",
    "SIBN": "Нефть и слабый рубль",
    "BANE": "Нефть и слабый рубль",
    "RNFT": "Нефть и слабый рубль",
    "TRNFP": "Нефть и слабый рубль",
    "BR": "Нефть и слабый рубль",
    "BM": "Нефть и слабый рубль",
    "NG": "Нефть и слабый рубль",
    "PLZL": "Золото и металлы",
    "UGLD": "Золото и металлы",
    "SELG": "Золото и металлы",
    "GMKN": "Золото и металлы",
    "RUAL": "Золото и металлы",
    "CHMF": "Золото и металлы",
    "NLMK": "Золото и металлы",
    "MAGN": "Золото и металлы",
    "ALRS": "Золото и металлы",
    "GD": "Золото и металлы",
    "GL": "Золото и металлы",
    "SV": "Золото и металлы",
    "PT": "Золото и металлы",
    "PD": "Золото и металлы",
    "GLDRUBF": "Золото и металлы",
    "SBER": "Внутренний цикл / КС ЦБ",
    "SBERP": "Внутренний цикл / КС ЦБ",
    "VTBR": "Внутренний цикл / КС ЦБ",
    "T": "Внутренний цикл / КС ЦБ",
    "SVCB": "Внутренний цикл / КС ЦБ",
    "BSPB": "Внутренний цикл / КС ЦБ",
    "CBOM": "Внутренний цикл / КС ЦБ",
    "MOEX": "Внутренний цикл / КС ЦБ",
    "SMLT": "Внутренний цикл / КС ЦБ",
    "PIKK": "Внутренний цикл / КС ЦБ",
    "ETLN": "Внутренний цикл / КС ЦБ",
    "AFKS": "Внутренний цикл / КС ЦБ",
    "MGNT": "Внутренний цикл / КС ЦБ",
    "X5": "Внутренний цикл / КС ЦБ",
    "MTSS": "Внутренний цикл / КС ЦБ",
    "AFLT": "Внутренний цикл / КС ЦБ",
    "IMOEXF": "Внутренний цикл / КС ЦБ",
    "MX": "Внутренний цикл / КС ЦБ",
    "YDEX": "IT и рост",
    "OZON": "IT и рост",
    "HEAD": "IT и рост",
    "POSI": "IT и рост",
    "ASTR": "IT и рост",
    "VKCO": "IT и рост",
    "DATA": "IT и рост",
    "DIAS": "IT и рост",
    "SI": "Валюта и облигации",
    "CR": "Валюта и облигации",
    "EU": "Валюта и облигации",
    "USDRUBF": "Валюта и облигации",
    "CNYRUBF": "Валюта и облигации",
    "EURRUBF": "Валюта и облигации",
}


@dataclass(frozen=True, slots=True)
class RiskMapFactorShare:
    label: str
    net_rub: float
    share_pct: float


@dataclass(frozen=True, slots=True)
class RiskMapShock:
    label: str
    pnl_rub: float
    pnl_pct: float


@dataclass(frozen=True, slots=True)
class PortfolioRiskMap:
    source_label: str
    total_equity_rub: float
    gross_exposure_rub: float
    net_exposure_rub: float
    leverage_ratio: float
    estimated_overnight_carry_rub: float
    factors: tuple[RiskMapFactorShare, ...]
    shocks: tuple[RiskMapShock, ...]
    warning_ru: str = ""


def _resolve_factor(ticker: str, instrument_type: str = "") -> FactorProfile:
    clean = (ticker or "").upper().split("_", maxsplit=1)[0].strip()
    if clean in _TICKER_BUCKET_MAP:
        return _FACTOR_BUCKETS[_TICKER_BUCKET_MAP[clean]]
    if len(clean) >= 4 and clean[:2] in _TICKER_BUCKET_MAP:
        return _FACTOR_BUCKETS[_TICKER_BUCKET_MAP[clean[:2]]]
    if instrument_type.lower() in {"bond", "currency"} or clean.startswith(("SU", "RU000", "CNY", "USD", "EUR")):
        return _FACTOR_BUCKETS["Валюта и облигации"]
    return _FACTOR_BUCKETS["Внутренний цикл / КС ЦБ"]


def _fmt_rub(val: float) -> str:
    return f"{val:,.0f}".replace(",", " ")


def _fmt_signed_rub(val: float) -> str:
    if abs(val) < 0.5:
        return "0 ₽"
    return f"{val:+,.0f} ₽".replace(",", " ")


def compute_portfolio_riskmap(
    snapshot: BrokerPortfolioSnapshot | None,
    profile: TraderProfile | None = None,
    moex_prices: Mapping[str, Mapping[str, float]] | None = None,
    *,
    margin_apr_pct: float = 24.0,
) -> PortfolioRiskMap | None:
    """Compute hidden macro factor exposures, leverage, overnight carry, and 4 macro shocks."""
    del moex_prices
    items: list[tuple[str, str, float, float]] = []  # (ticker, inst_type, signed_rub, abs_rub)
    total_equity = 0.0
    source_label = "Т-Инвестиции (Read-Only)"

    if snapshot is not None and snapshot.positions:
        total_equity = max(0.0, float(snapshot.total_value_rub))
        for p in snapshot.positions:
            if p.instrument_type.lower() == "currency":
                continue
            abs_val = abs(float(p.market_value_rub))
            if abs_val <= 1.0:
                continue
            sign = 1.0 if p.side == "long" else -1.0
            items.append((p.ticker, p.instrument_type, sign * abs_val, abs_val))
    elif profile is not None and profile.positions:
        source_label = "Ручной портфель"
        for p in profile.positions:
            est_val = abs(float(p.entry_price)) * 100.0
            if est_val <= 0:
                continue
            sign = 1.0 if p.side == "long" else -1.0
            items.append((p.ticker, "share", sign * est_val, est_val))
        total_equity = sum(x[3] for x in items)

    if not items:
        return None

    gross = sum(x[3] for x in items)
    net = sum(x[2] for x in items)
    denom = total_equity if total_equity > 0 else gross
    leverage = (gross / denom) if denom > 0 else 1.0
    borrowed = max(0.0, gross - total_equity * 1.05) if total_equity > 0 else 0.0
    overnight_carry = borrowed * (margin_apr_pct / 100.0) / 365.0

    by_bucket_net: dict[str, float] = {}
    by_bucket_abs: dict[str, float] = {}
    fx_pnl = 0.0
    oil_pnl = 0.0
    gold_pnl = 0.0
    rate_pnl = 0.0

    for ticker, inst_type, signed_rub, abs_rub in items:
        fp = _resolve_factor(ticker, inst_type)
        by_bucket_net[fp.bucket] = by_bucket_net.get(fp.bucket, 0.0) + signed_rub
        by_bucket_abs[fp.bucket] = by_bucket_abs.get(fp.bucket, 0.0) + abs_rub
        # Shocks: RUB +2%, Brent -5%, Gold +3%, CBR key rate +100bp
        fx_pnl += signed_rub * (fp.fx_rub_beta * 2.0 / 100.0)
        oil_pnl += signed_rub * (fp.oil_beta * -5.0 / 100.0)
        gold_pnl += signed_rub * (fp.gold_beta * 3.0 / 100.0)
        rate_pnl += signed_rub * (fp.rate_beta / 100.0)

    factors = tuple(
        RiskMapFactorShare(
            label=bucket,
            net_rub=round(by_bucket_net[bucket], 2),
            share_pct=round((abs_val / gross) * 100.0, 1),
        )
        for bucket, abs_val in sorted(by_bucket_abs.items(), key=lambda x: x[1], reverse=True)
    )
    shocks = (
        RiskMapShock("Укрепление рубля +2%", round(fx_pnl, 2), round((fx_pnl / denom) * 100.0, 2)),
        RiskMapShock("Нефть Brent −5%", round(oil_pnl, 2), round((oil_pnl / denom) * 100.0, 2)),
        RiskMapShock("Золото +3%", round(gold_pnl, 2), round((gold_pnl / denom) * 100.0, 2)),
        RiskMapShock("Ключевая ставка +100 б.п.", round(rate_pnl, 2), round((rate_pnl / denom) * 100.0, 2)),
    )

    warnings: list[str] = []
    if factors and factors[0].share_pct >= 55.0:
        warnings.append(
            f"Скрытая концентрация: {factors[0].share_pct:.0f}% портфеля сидит в факторе «{factors[0].label}»"
        )
    if leverage >= 1.35:
        warnings.append(
            f"Плечо {leverage:.2f}x (перенос позиции стоит ~{_fmt_rub(overnight_carry)} ₽/ночь при ~{margin_apr_pct:.0f}% годовых)"
        )

    return PortfolioRiskMap(
        source_label=source_label,
        total_equity_rub=round(total_equity, 2),
        gross_exposure_rub=round(gross, 2),
        net_exposure_rub=round(net, 2),
        leverage_ratio=round(leverage, 2),
        estimated_overnight_carry_rub=round(overnight_carry, 2),
        factors=factors,
        shocks=shocks,
        warning_ru="; ".join(warnings),
    )


def format_portfolio_riskmap_html(report: PortfolioRiskMap | None) -> str:
    """Render concise Russian Telegram HTML view for /riskmap."""
    if report is None:
        return (
            "<b>🗺 Карта скрытых рисков (/riskmap)</b>\n"
            "• Позиций пока нет.\n"
            "• Подключите портфель Т-Инвестиций в ЛС: <code>/connect</code>"
        )
    lines = [
        f"<b>🗺 Карта скрытых рисков · {html.escape(report.source_label)}</b>",
        f"• <b>Капитал:</b> <code>{_fmt_rub(report.total_equity_rub)} ₽</code> · "
        f"<b>Экспозиция:</b> <code>{_fmt_rub(report.gross_exposure_rub)} ₽</code> (плечо <b>{report.leverage_ratio:.2f}x</b>)",
    ]
    if report.estimated_overnight_carry_rub >= 1.0:
        lines.append(
            f"• <b>Оценка переноса плеча:</b> ~<code>{_fmt_rub(report.estimated_overnight_carry_rub)} ₽</code> / ночь"
        )
    if report.warning_ru:
        lines.append(f"⚠️ <b>{html.escape(report.warning_ru)}</b>")

    lines.append("\n<b>Реальная факторная нагрузка:</b>")
    for f in report.factors:
        bar_n = max(1, min(10, round(f.share_pct / 10.0)))
        bar = "▓" * bar_n + "░" * (10 - bar_n)
        sign_lbl = "лонг" if f.net_rub >= 0 else "шорт"
        lines.append(
            f"• <b>{html.escape(f.label)}</b>: {bar} <b>{f.share_pct:.0f}%</b> ({sign_lbl} {_fmt_rub(abs(f.net_rub))} ₽)"
        )

    lines.append("\n<b>Стресс-оценка макро-шоков:</b>")
    for s in report.shocks:
        dot = "🟢" if s.pnl_rub > 0 else ("🔴" if s.pnl_rub < 0 else "⚪")
        lines.append(
            f"{dot} {html.escape(s.label)} → <b>{_fmt_signed_rub(s.pnl_rub)}</b> ({signed_float(s.pnl_pct, 2)}%)"
        )
    return "\n".join(lines)
