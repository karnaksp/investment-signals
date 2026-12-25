"""Pure domain models for mobile-first PNG charts, MOEX sector heatmap, and market mood pulse."""

from __future__ import annotations

import html
import math
import re
import statistics
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, TypeVar

from tinvest_signal_engine.domain.futures_expiration import (
    filter_front_month_forts_prices,
    lookup_moex_record,
)
from tinvest_signal_engine.domain.market_regime import MOEX_HOLIDAY_DATES
from tinvest_signal_engine.domain.text_utils import truncate_text_ellipsis

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

_TVal = TypeVar("_TVal")

_CRYPTO_TICKER_EXACT: frozenset[str] = frozenset({"BTC", "ETH", "SOL", "XRP", "TRX"})
_CRYPTO_TICKER_PREFIXES: tuple[str, ...] = (
    "BTCUSD",
    "ETHUSD",
    "SOLUSD",
    "XRPUSD",
    "TRXUSD",
    "BTCF",
    "ETHF",
    "SOLF",
    "IBIT",
    "ETHA",
)
_GLOBAL_INDEX_PERPS: frozenset[str] = frozenset({"SP500F", "QQQF"})
_QUARTERLY_CRYPTO_RE = re.compile(r"^(?:IB|BT)[FGHJKMNQUVXZ]\d$")


def is_crypto_instrument(inst_or_ticker: str) -> bool:
    """Return True when the ticker or instrument id refers to a crypto asset/derivative."""
    ticker = (inst_or_ticker or "").upper().strip().split("_", maxsplit=1)[0].strip()
    if not ticker:
        return False
    return (
        ticker in _CRYPTO_TICKER_EXACT
        or ticker.startswith(_CRYPTO_TICKER_PREFIXES)
        or bool(_QUARTERLY_CRYPTO_RE.fullmatch(ticker))
    )


def is_neo_or_crypto_instrument(inst_or_ticker: str, class_code: str = "") -> bool:
    """Return True for SPBDMFUT/PERPA neo-assets, US index perps, and crypto instruments."""
    raw = (inst_or_ticker or "").upper().strip()
    parts = raw.split("_", maxsplit=1)
    ticker = parts[0].strip()
    embedded_cls = parts[1].strip() if len(parts) > 1 else ""
    cls = (class_code or embedded_cls).upper().strip()
    if cls == "SPBDMFUT":
        return True
    if ticker.endswith(("PERPA", "PERP")) or ticker in _GLOBAL_INDEX_PERPS:
        return True
    return is_crypto_instrument(ticker)


def filter_moex_session_prices(moex_prices: Mapping[str, _TVal]) -> dict[str, _TVal]:
    """Exclude SPBDMFUT neo-assets and crypto instruments from MOEX session summaries."""
    return {
        k: v
        for k, v in (moex_prices or {}).items()
        if not is_neo_or_crypto_instrument(str(k))
    }

_MONTHS_SHORT_RU: tuple[str, ...] = (
    "", "янв", "фев", "мар", "апр", "мая", "июн", "июл", "авг", "сен", "окт", "ноя", "дек",
)
_WEEKDAY_GEN_RU: tuple[str, ...] = (
    "понедельника", "вторника", "среды", "четверга", "пятницы", "субботы", "воскресенья",
)


def format_pulse_basis(now_msk: datetime) -> tuple[bool, str]:
    """Return (is_closed_basis, Russian basis note) for /pulse weekday vs off-hours/weekend clarity."""
    today = now_msk.date()
    is_holiday = today in MOEX_HOLIDAY_DATES
    is_weekend = today.weekday() in {5, 6}
    is_weekday_night = (not is_weekend and not is_holiday) and (
        now_msk.hour < 6 or (now_msk.hour == 6 and now_msk.minute < 50)
    )
    if is_weekend or is_holiday or is_weekday_night:
        prev = today - timedelta(days=1)
        for _ in range(14):
            if prev.weekday() not in {5, 6} and prev not in MOEX_HOLIDAY_DATES:
                break
            prev -= timedelta(days=1)
        wd_gen = _WEEKDAY_GEN_RU[prev.weekday()]
        if is_holiday:
            suffix = "праздник MOEX (биржа закрыта)"
        elif is_weekend:
            suffix = "мировые рынки и FORTS закрыты"
        else:
            suffix = "ночной перерыв (биржа закрыта до 06:50 МСК)"
        return True, f"По итогам {wd_gen}, {prev.day} {_MONTHS_SHORT_RU[prev.month]} · {suffix}"
    return False, f"Текущий день · {now_msk.day} {_MONTHS_SHORT_RU[now_msk.month]}, {now_msk:%H:%M} МСК"


SECTOR_MAP: dict[str, str] = {
    "SBER": "Финансы", "SBERP": "Финансы", "VTBR": "Финансы", "T": "Финансы",
    "TCSG": "Финансы", "MOEX": "Финансы", "CBOM": "Финансы", "BSPB": "Финансы",
    "AFKS": "Финансы", "RENI": "Финансы", "SVCB": "Финансы", "CARM": "Финансы",
    "GAZP": "Нефтегаз", "LKOH": "Нефтегаз", "ROSN": "Нефтегаз", "NVTK": "Нефтегаз",
    "TATN": "Нефтегаз", "TATNP": "Нефтегаз", "SNGS": "Нефтегаз", "SNGSP": "Нефтегаз",
    "SIBN": "Нефтегаз", "TRNFP": "Нефтегаз", "BANE": "Нефтегаз", "RNFT": "Нефтегаз",
    "GMKN": "Металлы", "PLZL": "Металлы", "ALRS": "Металлы", "CHMF": "Металлы",
    "NLMK": "Металлы", "MAGN": "Металлы", "RUAL": "Металлы", "SELG": "Металлы",
    "UGLD": "Металлы", "MTLR": "Металлы", "MTLRP": "Металлы", "ENPG": "Металлы",
    "YDEX": "IT и ритейл", "YNDX": "IT и ритейл", "OZON": "IT и ритейл", "MGNT": "IT и ритейл", "X5": "IT и ритейл",
    "FIVE": "IT и ритейл", "VKCO": "IT и ритейл", "POSI": "IT и ритейл", "ASTR": "IT и ритейл",
    "HEAD": "IT и ритейл", "HHRU": "IT и ритейл", "MTSS": "IT и ритейл", "RTKM": "IT и ритейл", "RTKMP": "IT и ритейл",
    "FIXR": "IT и ритейл", "WUSH": "IT и ритейл", "MDMG": "IT и ритейл",
    "BELU": "IT и ритейл", "DATA": "IT и ритейл", "DIAS": "IT и ритейл", "MVID": "IT и ритейл",
    "IRAO": "Энергетика и пром.", "HYDR": "Энергетика и пром.", "FEES": "Энергетика и пром.",
    "PHOR": "Энергетика и пром.", "AKRN": "Энергетика и пром.", "PIKK": "Энергетика и пром.",
    "SMLT": "Энергетика и пром.", "ETLN": "Энергетика и пром.", "AFLT": "Энергетика и пром.",
    "FLOT": "Энергетика и пром.", "SGZH": "Энергетика и пром.", "UNAC": "Энергетика и пром.",
    "EUTR": "Энергетика и пром.",
}


_TICKER_INDUSTRY_RU: dict[str, str] = {
    # Девелопмент (was grouped into Энергетика и пром. for 6-bucket heatmap)
    "SMLT": "Девелопмент", "PIKK": "Девелопмент", "ETLN": "Девелопмент",
    # Транспорт и логистика
    "AFLT": "Транспорт", "FLOT": "Транспорт", "NKHP": "Агро и логистика",
    # Удобрения и химия
    "PHOR": "Удобрения и химия", "AKRN": "Удобрения и химия",
    # Электроэнергетика
    "IRAO": "Электроэнергетика", "HYDR": "Электроэнергетика", "FEES": "Электроэнергетика",
    # Леспром / авиастроение / АЗС
    "SGZH": "Лесопромышленность", "UNAC": "Авиастроение", "EUTR": "Топливный ритейл",
    # Телеком / Ритейл / IT / Медицина (granular vs IT и ритейл heatmap bucket)
    "MTSS": "Телеком", "RTKM": "Телеком", "RTKMP": "Телеком",
    "MGNT": "Ритейл", "X5": "Ритейл", "FIVE": "Ритейл", "FIXR": "Ритейл",
    "MVID": "Ритейл", "BELU": "Потребительский", "OZON": "E-commerce",
    "YDEX": "IT и технологии", "YNDX": "IT и технологии", "VKCO": "IT и технологии",
    "POSI": "Кибербезопасность", "ASTR": "IT и технологии", "HEAD": "IT и технологии",
    "HHRU": "IT и технологии", "DATA": "IT и технологии", "DIAS": "IT и технологии",
    "WUSH": "Шеринг и мобильность", "MDMG": "Медицина",
    # Криптовалюта (SPBDMFUT neo-perps & SPBFUT crypto futures)
    "BTCUSDPERPA": "Криптовалюта", "ETHUSDPERPA": "Криптовалюта",
    "SOLUSDPERPA": "Криптовалюта", "XRPUSDPERPA": "Криптовалюта",
    "TRXUSDPERPA": "Криптовалюта",
    "BTCUSDF": "Криптовалюта", "ETHUSDF": "Криптовалюта", "SOLUSDF": "Криптовалюта",
    # ИИ и технологии (SPBDMFUT neo-assets)
    "ANTPERPA": "ИИ и технологии", "NBISPERPA": "ИИ и технологии",
    "PLTRPERPA": "ИИ и технологии", "MSFTPERPA": "ИИ и технологии",
    # Полупроводники и ИИ (SPBDMFUT neo-assets)
    "NVDAPERPA": "Полупроводники и ИИ", "AMDPERPA": "Полупроводники и ИИ",
    "INTCPERPA": "Полупроводники и ИИ", "MUPERPA": "Полупроводники и ИИ",
    # Бигтех США (SPBDMFUT neo-assets)
    "AAPLPERPA": "Бигтех США", "AMZNPERPA": "Бигтех США",
    "GOOGLPERPA": "Бигтех США", "METAPERPA": "Бигтех США", "NFLXPERPA": "Бигтех США",
    # Электромобили и ИИ (SPBDMFUT neo-assets)
    "TSLAPERPA": "Электромобили и ИИ",
    # Финтех и крипто США (SPBDMFUT neo-assets)
    "COINPERPA": "Финтех и крипто США", "MSTRPERPA": "Финтех и крипто США",
    "HOODPERPA": "Финтех и крипто США",
}


def resolve_ticker_industry_ru(ticker: str, class_code: str = "") -> str:
    """Return granular Russian industry label for single-ticker cards (/snap)."""
    raw = (ticker or "").upper().strip()
    parts = raw.split("_", maxsplit=1)
    clean = parts[0].strip()
    embedded_cls = parts[1].strip() if len(parts) > 1 else ""
    cls = (class_code or embedded_cls).upper().strip()
    if clean in _TICKER_INDUSTRY_RU:
        return _TICKER_INDUSTRY_RU[clean]
    if is_crypto_instrument(clean):
        return "Криптовалюта"
    if cls == "SPBDMFUT" or clean.endswith(("PERPA", "PERP")):
        return "Неоактивы США"
    if cls == "SPBFUT":
        return "Фьючерсы"
    return SECTOR_MAP.get(clean, "Энергетика и пром.")


_SESSION_PHASE_RU: dict[str, str] = {
    "MORNING_THIN_07_10": "Утренняя тонкая сессия",
    "MORNING_THIN": "Утренняя тонкая сессия",
    "MORNING_SESSION": "Утренняя сессия MOEX",
    "OPENING_AUCTION_0950_1000": "Аукцион открытия MOEX",
    "OPENING_AUCTION": "Аукцион открытия MOEX",
    "MAIN_OPEN_10_1030": "Открытие основной сессии",
    "MAIN_OPEN": "Открытие основной сессии",
    "MAIN_ACTIVE": "Основная сессия MOEX",
    "MAIN_SESSION": "Основная сессия MOEX",
    "DAY_CLEARING_1400": "Дневной клиринг FORTS",
    "DAY_CLEARING": "Дневной клиринг FORTS",
    "US_OPEN_1630": "Открытие США",
    "US_OPEN": "Открытие США",
    "CLEARING": "Клиринг FORTS",
    "CLOSE_AUCTION_1840": "Аукцион закрытия MOEX",
    "CLOSE_AUCTION": "Аукцион закрытия MOEX",
    "CLOSING_AUCTION": "Аукцион закрытия MOEX",
    "EVENING_CLEARING_1850": "Вечерний клиринг FORTS",
    "EVENING_CLEARING": "Вечерний клиринг FORTS",
    "EVENING_SESSION_19_2350": "Вечерняя сессия MOEX",
    "EVENING_SESSION": "Вечерняя сессия MOEX",
    "WEEKEND_THIN_SESSION": "Выходная сессия MOEX (±3%)",
    "WEEKEND_SESSION": "Выходная сессия MOEX (±3%)",
    "WEEKEND_THIN": "Выходная сессия MOEX (±3%)",
    "PREMARKET": "Премаркет MOEX",
    "PRE_MARKET": "Премаркет MOEX",
    "CLOSED": "Биржа закрыта",
    "OFF_HOURS": "Биржа закрыта",
    "HOLIDAY": "Праздник — MOEX закрыта",
    "MOEX_HOLIDAY_DAY": "Праздник — MOEX закрыта",
}

TICKER_NAMES_RU: dict[str, str] = {
    "SBER": "Сбербанк", "SBERP": "Сбербанк (преф)", "VTBR": "ВТБ", "T": "Т-Технологии",
    "TCSG": "Т-Технологии", "MOEX": "Мосбиржа", "GAZP": "Газпром", "LKOH": "Лукойл",
    "ROSN": "Роснефть", "NVTK": "Новатэк", "TATN": "Татнефть", "TATNP": "Татнефть (преф)",
    "SNGS": "Сургутнефтегаз", "SNGSP": "Сургутнефтегаз (преф)", "GMKN": "Норникель",
    "PLZL": "Полюс", "ALRS": "Алроса", "CHMF": "Северсталь", "NLMK": "НЛМК",
    "MAGN": "ММК", "RUAL": "Русал", "YDEX": "Яндекс", "OZON": "Ozon", "MGNT": "Магнит",
    "AFLT": "Аэрофлот", "MTSS": "МТС", "MTLR": "Мечел", "MTLRP": "Мечел (преф)",
    "RTKM": "Ростелеком", "RTKMP": "Ростелеком (преф)", "SMLT": "Самолет", "PIKK": "ПИК",
    "GD": "Фьючерс на золото", "SV": "Фьючерс на серебро", "PT": "Фьючерс на платину",
    "PD": "Фьючерс на палладий", "BR": "Нефть Brent", "NG": "Природный газ",
    "MX": "Индекс Мосбиржи", "MM": "Мини-индекс Мосбиржи", "SI": "Доллар / Рубль",
    "CR": "Юань / Рубль", "SR": "Фьючерс на Сбер", "GZ": "Фьючерс на Газпром",
    "BM": "Мини-Brent", "GL": "Золото (₽)",
    "EU": "Евро / Рубль", "RI": "Индекс РТС",
    "NA": "Индекс Nasdaq 100", "W4": "Пшеница (индекс СРТ)",
    "IMOEX": "Индекс Мосбиржи", "IMOEXF": "Индекс Мосбиржи (вечный)",
    "USDRUBF": "Доллар / Рубль (вечный)", "CNYRUBF": "Юань / Рубль (вечный)",
    "EURRUBF": "Евро / Рубль (вечный)", "GLDRUBF": "Золото / Рубль (вечный)",
    "YNDX": "Яндекс", "GOLD": "Фьючерс на золото",
    "USD": "Доллар / Рубль", "EUR": "Евро / Рубль", "CNY": "Юань / Рубль", "RTS": "Индекс РТС",
    "X5": "ИКС 5", "POSI": "Группа Позитив", "ASTR": "Группа Астра", "HEAD": "Хэдхантер",
    "VKCO": "ВК", "SVCB": "Совкомбанк", "BSPB": "Банк Санкт-Петербург", "CBOM": "МКБ",
    "SELG": "Селигдар", "UGLD": "ЮГК", "PHOR": "ФосАгро", "AKRN": "Акрон",
    "IRAO": "Интер РАО", "HYDR": "РусГидро", "FEES": "Россети", "FLOT": "Совкомфлот",
    "BELU": "НоваБев Групп", "DATA": "Аренадата", "DIAS": "Диасофт", "MVID": "М.Видео",
    "FIXR": "Фикс Прайс", "WUSH": "ВУШ", "MDMG": "Мать и дитя", "ETLN": "Эталон",
    "SGZH": "Сегежа", "UNAC": "ОАК", "EUTR": "ЕвроТранс", "CARM": "КарМани",
    "RNFT": "РуссНефть", "TRNFP": "Транснефть (преф)", "SIBN": "Газпром нефть",
    "BANE": "Башнефть", "ENPG": "Эн+ Груп", "RENI": "Ренессанс Страхование",
    "AFKS": "АФК Система",
    "BTCUSDPERPA": "Bitcoin (Neo)", "ETHUSDPERPA": "Ethereum (Neo)",
    "SOLUSDPERPA": "Solana (Neo)", "XRPUSDPERPA": "Ripple (Neo)",
    "TRXUSDPERPA": "Tron (Neo)",
    "BTCUSDF": "Bitcoin (вечный фьючерс)", "ETHUSDF": "Ethereum (вечный фьючерс)",
    "SOLUSDF": "Solana (вечный фьючерс)",
    "ANTPERPA": "Anthropic (Neo)", "NBISPERPA": "Nebius (Neo)",
    "PLTRPERPA": "Palantir (Neo)", "MSFTPERPA": "Microsoft (Neo)",
    "NVDAPERPA": "NVIDIA (Neo)", "AMDPERPA": "AMD (Neo)",
    "INTCPERPA": "Intel (Neo)", "MUPERPA": "Micron (Neo)",
    "AAPLPERPA": "Apple (Neo)", "AMZNPERPA": "Amazon (Neo)",
    "GOOGLPERPA": "Alphabet (Neo)", "METAPERPA": "Meta (Neo)",
    "NFLXPERPA": "Netflix (Neo)", "TSLAPERPA": "Tesla (Neo)",
    "COINPERPA": "Coinbase (Neo)", "MSTRPERPA": "Strategy (Neo)",
    "HOODPERPA": "Robinhood (Neo)",
}


def format_session_phase_ru(phase: str) -> str:
    raw = (phase or "").strip()
    if not raw:
        return "MOEX"
    return _SESSION_PHASE_RU.get(raw.upper(), raw)


def resolve_ticker_name_ru(ticker: str) -> str:
    clean = (ticker or "").upper().split("_")[0].strip()
    if clean in TICKER_NAMES_RU:
        return TICKER_NAMES_RU[clean]
    if len(clean) == 4 and clean[:2] in TICKER_NAMES_RU:
        return TICKER_NAMES_RU[clean[:2]]
    return ""


@dataclass(frozen=True, slots=True)
class IntradayPoint:
    label: str
    price: float
    vwap: float = 0.0
    high: float = 0.0
    low: float = 0.0
    open_price: float = 0.0
    activity: int = 0
    date_label: str = ""
    buy_volume: float = 0.0
    sell_volume: float = 0.0
    open_interest: float | None = None


@dataclass(frozen=True, slots=True)
class OrderflowChartMetrics:
    """Exact order-flow, VWAP ±1σ, VPVR (POC / VA 70%), OI, and absorption metrics."""

    deltas: tuple[float, ...]
    cvd: tuple[float, ...]
    vwap: tuple[float, ...]
    vwap_sd1: tuple[float, ...]
    oi_values: tuple[float | None, ...]
    delta_oi: tuple[float, ...]
    has_oi: bool
    total_buy: float
    total_sell: float
    buy_pct: float
    vp_lo: float
    vp_step: float
    vp_buy_bins: tuple[float, ...]
    vp_sell_bins: tuple[float, ...]
    vp_va_indices: frozenset[int]
    poc_price: float
    vah_price: float
    val_price: float
    absorption_markers: tuple[tuple[int, str, str], ...]


def _fmt_compact_delta(val: float) -> str:
    sign = "+" if val > 0 else ("-" if val < 0 else "")
    av = abs(val)
    if av >= 1_000_000:
        return f"{sign}{av / 1_000_000:.1f}M"
    if av >= 10_000:
        return f"{sign}{av / 1_000:.0f}K"
    if av >= 1_000:
        return f"{sign}{av / 1_000:.1f}K"
    return f"{sign}{round(av)}"


def compute_orderflow_chart_metrics(
    points: Sequence[IntradayPoint],
    *,
    num_bins: int = 24,
) -> OrderflowChartMetrics | None:
    """Compute exact Delta/CVD, O(n) VWAP ±1σ, VPVR POC/VA70, OI/ΔOI, and absorption markers."""
    n = len(points)
    if n < 4:
        return None
    vols = [max(0.0, float(p.buy_volume)) + max(0.0, float(p.sell_volume)) for p in points]
    total_vol = sum(vols)
    if total_vol <= 0.0:
        return None

    total_buy = sum(max(0.0, float(p.buy_volume)) for p in points)
    total_sell = sum(max(0.0, float(p.sell_volume)) for p in points)
    buy_pct = (total_buy / total_vol) * 100.0

    deltas: list[float] = []
    cvd: list[float] = []
    vwap_list: list[float] = []
    sd1_list: list[float] = []
    cum_d = 0.0
    cum_v = 0.0
    cum_pv = 0.0
    cum_pv2 = 0.0

    for p, v in zip(points, vols, strict=False):
        bv = max(0.0, float(p.buy_volume))
        sv = max(0.0, float(p.sell_volume))
        d = bv - sv
        cum_d += d
        deltas.append(d)
        cvd.append(cum_d)

        hi = p.high if p.high > 0 else p.price
        lo = p.low if p.low > 0 else p.price
        tp = (hi + lo + p.price) / 3.0 if (hi > 0 and lo > 0) else p.price
        bar_px = p.vwap if p.vwap > 0 else tp
        w = v if v > 0 else (float(p.activity) if p.activity > 0 else 1.0)
        cum_v += w
        cum_pv += bar_px * w
        cum_pv2 += (bar_px * bar_px) * w
        vw = cum_pv / cum_v
        var = max(0.0, (cum_pv2 / cum_v) - (vw * vw))
        vwap_list.append(vw)
        sd1_list.append(math.sqrt(var))

    # Forward-fill positive Open Interest
    raw_oi = [p.open_interest if (p.open_interest is not None and p.open_interest > 0) else None for p in points]
    has_oi = sum(1 for v in raw_oi if v is not None) >= 2
    oi_filled: list[float | None] = []
    last_oi: float | None = None
    for v in raw_oi:
        if v is not None:
            last_oi = float(v)
        oi_filled.append(last_oi)
    delta_oi: list[float] = []
    for i, cur in enumerate(oi_filled):
        prev = oi_filled[i - 1] if i > 0 else None
        if cur is not None and prev is not None:
            delta_oi.append(cur - prev)
        else:
            delta_oi.append(0.0)

    # Volume Profile (VPVR)
    pos_lows = [p.low if p.low > 0 else p.price for p in points if p.price > 0]
    pos_highs = [p.high if p.high > 0 else p.price for p in points if p.price > 0]
    vp_lo = min(pos_lows)
    vp_hi = max(pos_highs)
    nbins = max(8, min(40, int(num_bins)))
    vp_step = (vp_hi - vp_lo) / nbins if vp_hi > vp_lo else max(vp_hi * 0.001, 1e-4)
    buy_bins = [0.0] * nbins
    sell_bins = [0.0] * nbins

    for p in points:
        bv = max(0.0, float(p.buy_volume))
        sv = max(0.0, float(p.sell_volume))
        if bv + sv <= 0:
            continue
        p_l = p.low if p.low > 0 else p.price
        p_h = p.high if p.high > 0 else p.price
        if p_h < p_l:
            p_l, p_h = p_h, p_l
        span = p_h - p_l
        if span <= 1e-9:
            bi = min(nbins - 1, max(0, int((p_l - vp_lo) / vp_step)))
            buy_bins[bi] += bv
            sell_bins[bi] += sv
            continue
        for bi in range(nbins):
            b0 = vp_lo + bi * vp_step
            b1 = b0 + vp_step
            ov = min(p_h, b1) - max(p_l, b0)
            if ov > 0:
                frac = ov / span
                buy_bins[bi] += bv * frac
                sell_bins[bi] += sv * frac

    tot_bins = [buy_bins[i] + sell_bins[i] for i in range(nbins)]
    poc_idx = max(range(nbins), key=lambda i: tot_bins[i])
    poc_price = vp_lo + (poc_idx + 0.5) * vp_step

    tot_vp = sum(tot_bins)
    va_set: set[int] = {poc_idx}
    va_vol = tot_bins[poc_idx]
    li, ri = poc_idx - 1, poc_idx + 1
    while va_vol < tot_vp * 0.70 and (li >= 0 or ri < nbins):
        lv = tot_bins[li] if li >= 0 else -1.0
        rv = tot_bins[ri] if ri < nbins else -1.0
        if lv >= rv:
            va_set.add(li)
            va_vol += max(0.0, lv)
            li -= 1
        else:
            va_set.add(ri)
            va_vol += max(0.0, rv)
            ri += 1
    val_price = vp_lo + min(va_set) * vp_step
    vah_price = vp_lo + (max(va_set) + 1) * vp_step

    # Absorption & delta-spike markers (capped to top 6 to avoid clutter)
    med_vol = statistics.median(vols)
    abs_deltas = [abs(d) for d in deltas if abs(d) > 0]
    med_abs_d = statistics.median(abs_deltas) if abs_deltas else 0.0
    spike_thr = max(2.8 * med_abs_d, 1e-6)
    raw_markers: list[tuple[int, float, int, str, str]] = []  # (priority, abs_d, idx, kind, lbl)
    for i, p in enumerate(points):
        v = vols[i]
        d = deltas[i]
        if v < med_vol or v <= 0:
            continue
        op = p.open_price if p.open_price > 0 else p.price
        cl = p.price
        if cl >= op and d < -0.10 * v:
            raw_markers.append((2, abs(d), i, "buy_abs", _fmt_compact_delta(d)))
        elif cl <= op and d > 0.10 * v:
            raw_markers.append((2, abs(d), i, "sell_abs", _fmt_compact_delta(d)))
        elif med_abs_d > 0 and abs(d) >= spike_thr:
            kind = "spike_up" if d > 0 else "spike_dn"
            raw_markers.append((1, abs(d), i, kind, _fmt_compact_delta(d)))
    raw_markers.sort(key=lambda item: (item[0], item[1]), reverse=True)
    top_markers = sorted(raw_markers[:6], key=lambda item: item[2])
    absorption_markers = tuple((idx, kind, lbl) for _, _, idx, kind, lbl in top_markers)

    return OrderflowChartMetrics(
        deltas=tuple(deltas),
        cvd=tuple(cvd),
        vwap=tuple(vwap_list),
        vwap_sd1=tuple(sd1_list),
        oi_values=tuple(oi_filled),
        delta_oi=tuple(delta_oi),
        has_oi=has_oi,
        total_buy=total_buy,
        total_sell=total_sell,
        buy_pct=buy_pct,
        vp_lo=vp_lo,
        vp_step=vp_step,
        vp_buy_bins=tuple(buy_bins),
        vp_sell_bins=tuple(sell_bins),
        vp_va_indices=frozenset(va_set),
        poc_price=poc_price,
        vah_price=vah_price,
        val_price=val_price,
        absorption_markers=absorption_markers,
    )


@dataclass(frozen=True, slots=True)
class IntradayChartSeries:
    ticker: str
    instrument_id: str
    points: tuple[IntradayPoint, ...]
    last_price: float
    change_pct: float = 0.0
    pdh: float | None = None
    pdl: float | None = None
    prev_close: float | None = None
    spread_bps: float | None = None
    session_label: str = "MOEX"
    period_label: str = ""
    display_name: str = ""
    position_side: str | None = None
    position_entry: float | None = None
    position_pnl_pct: float | None = None
    alert_prices: tuple[float, ...] = ()
    timeframe_label: str = ""
    bar_label: str = ""
    obi: float | None = None
    source_badge: str = ""
    global_parity_note: str = ""


def format_bar_interval_ru(minutes: int) -> str:
    """Format bar interval in compact Russian ('5м', '15м', '30м', '1ч', '2ч', '4ч')."""
    m = max(1, int(minutes))
    if m >= 60 and m % 60 == 0:
        return f"{m // 60}ч"
    return f"{m}м"


def compute_ema_series(values: Sequence[float], period: int = 9) -> tuple[float, ...]:
    """Compute standard exponential moving average seeded with the first value."""
    if not values:
        return ()
    p = max(1, int(period))
    k = 2.0 / (p + 1.0)
    ema = float(values[0])
    out: list[float] = [ema]
    for v in values[1:]:
        fv = float(v)
        ema = fv * k + ema * (1.0 - k)
        out.append(ema)
    return tuple(out)


def compute_rsi_series(values: Sequence[float], period: int = 14) -> tuple[float, ...]:
    """Compute Wilder RSI series with graceful expanding-window fallback for short inputs."""
    n = len(values)
    if n < 2:
        return ()
    p = max(2, int(period))
    gains = [0.0] * n
    losses = [0.0] * n
    for i in range(1, n):
        delta = float(values[i]) - float(values[i - 1])
        if delta > 0.0:
            gains[i] = delta
        elif delta < 0.0:
            losses[i] = -delta

    rsi = [50.0] * n
    if n <= p:
        cum_g = 0.0
        cum_l = 0.0
        for i in range(1, n):
            cum_g += gains[i]
            cum_l += losses[i]
            if cum_l <= 1e-12:
                rsi[i] = 100.0 if cum_g > 1e-12 else 50.0
            else:
                rs = cum_g / cum_l
                rsi[i] = 100.0 - (100.0 / (1.0 + rs))
        return tuple(rsi)

    avg_g = sum(gains[1 : p + 1]) / p
    avg_l = sum(losses[1 : p + 1]) / p
    for i in range(p, n):
        if i > p:
            avg_g = (avg_g * (p - 1) + gains[i]) / p
            avg_l = (avg_l * (p - 1) + losses[i]) / p
        if avg_l <= 1e-12:
            rsi[i] = 100.0 if avg_g > 1e-12 else 50.0
        else:
            rs = avg_g / avg_l
            rsi[i] = 100.0 - (100.0 / (1.0 + rs))

    first_val = rsi[p]
    for i in range(1, p):
        t = i / p
        rsi[i] = 50.0 + (first_val - 50.0) * t
    return tuple(rsi)


def resample_intraday_points(points: Sequence[IntradayPoint], factor: int) -> tuple[IntradayPoint, ...]:
    """Aggregate consecutive OHLCV IntradayPoint bars by an integer factor."""
    clean = [p for p in points if p.price > 0]
    f = max(1, int(factor))
    if f <= 1 or len(clean) <= 1:
        return tuple(clean)
    out: list[IntradayPoint] = []
    for i in range(0, len(clean), f):
        chunk = clean[i : i + f]
        first = chunk[0]
        last = chunk[-1]
        op = first.open_price if first.open_price > 0 else first.price
        cl = last.price
        high_vals = [p.high if p.high > 0 else p.price for p in chunk]
        high_vals.extend((op, cl))
        hi = max(high_vals)
        pos_lows = [p.low for p in chunk if p.low > 0] + [p.price for p in chunk if p.price > 0] + [op, cl]
        lo = min(pos_lows) if pos_lows else min(op, cl)
        act = sum(max(0, int(p.activity)) for p in chunk)
        buy_v = sum(max(0.0, float(p.buy_volume)) for p in chunk)
        sell_v = sum(max(0.0, float(p.sell_volume)) for p in chunk)
        last_oi: float | None = None
        vwap_num = 0.0
        vwap_den = 0.0
        last_pos_vwap = 0.0
        for p in chunk:
            if p.open_interest is not None and p.open_interest > 0:
                last_oi = float(p.open_interest)
            if p.vwap > 0:
                pv_w = max(0.0, float(p.buy_volume)) + max(0.0, float(p.sell_volume))
                w = pv_w if pv_w > 0 else (float(p.activity) if p.activity > 0 else 1.0)
                vwap_num += p.vwap * w
                vwap_den += w
                last_pos_vwap = p.vwap
        vwap = (vwap_num / vwap_den) if vwap_den > 0 else last_pos_vwap
        out.append(
            IntradayPoint(
                label=first.label,
                price=cl,
                vwap=vwap,
                high=hi,
                low=lo,
                open_price=op,
                activity=act,
                date_label=first.date_label,
                buy_volume=buy_v,
                sell_volume=sell_v,
                open_interest=last_oi,
            )
        )
    return tuple(out)


def scale_chart_points_for_timeframe(
    points: Sequence[IntradayPoint],
    *,
    timeframe: str,
    base_bucket_minutes: int,
) -> tuple[tuple[IntradayPoint, ...], int, str]:
    """Slice points to the requested chart timeframe and adaptively scale bar interval."""
    clean = [p for p in points if p.price > 0]
    tf = (timeframe or "1d").strip().lower()
    if tf not in {"1d", "3d", "7d"}:
        tf = "1d"
    bm = max(1, int(base_bucket_minutes))
    if not clean:
        prefix = {"1d": "Сегодня", "3d": "3 дня", "7d": "7 дней"}[tf]
        return (), bm, f"{prefix} · {format_bar_interval_ru(bm)}"

    ordered_dates = list(dict.fromkeys(p.date_label for p in clean if p.date_label))
    if tf == "1d":
        if ordered_dates:
            latest_date = ordered_dates[-1]
            day_pts = [p for p in clean if p.date_label == latest_date]
            selected = day_pts if len(day_pts) >= 12 else clean[-min(len(clean), 48) :]
        else:
            selected = clean[-min(len(clean), 72) :]
        if len(selected) > 144:
            factor = 6
        elif len(selected) > 72:
            factor = 3
        else:
            factor = 1
        title = "Сегодня"
    elif tf == "3d":
        if ordered_dates:
            keep_dates = set(ordered_dates[-3:])
            d_pts = [p for p in clean if p.date_label in keep_dates]
            selected = d_pts if len(d_pts) >= 12 else clean[-min(len(clean), 72) :]
        else:
            selected = clean[-min(len(clean), 96) :]
        factor = 2 if len(selected) > 84 else 1
        title = "3 дня"
    else:
        if ordered_dates:
            keep_dates = set(ordered_dates[-7:])
            d_pts = [p for p in clean if p.date_label in keep_dates]
            selected = d_pts if len(d_pts) >= 12 else clean[-min(len(clean), 140) :]
        else:
            selected = clean[-min(len(clean), 168) :]
        if len(selected) > 150:
            factor = 4
        elif len(selected) > 90:
            factor = 2
        else:
            factor = 1
        title = "7 дней"

    scaled = resample_intraday_points(selected, factor)
    eff_bm = bm * factor
    return scaled, eff_bm, f"{title} · {format_bar_interval_ru(eff_bm)}"


@dataclass(frozen=True, slots=True)
class HeatmapTile:
    ticker: str
    sector: str
    price: float
    change_pct: float


@dataclass(frozen=True, slots=True)
class SectorHeatmapData:
    sectors: tuple[tuple[str, tuple[HeatmapTile, ...]], ...]
    total_instruments: int
    advancing: int
    declining: int
    top_gainers: tuple[HeatmapTile, ...]
    top_losers: tuple[HeatmapTile, ...]
    session_label: str = "MOEX"
    updated_label: str = ""


@dataclass(frozen=True, slots=True)
class MarketPulseCardData:
    score: int  # 0..100
    mood_label: str
    persona_title: str
    discipline_tip: str
    session_label: str
    imoex_change_pct: float | None = None
    rub_change_pct: float | None = None
    breadth_pct: float | None = None
    brent_change_pct: float | None = None
    gold_change_pct: float | None = None
    news_positive: int = 0
    news_negative: int = 0
    top_headline: str = ""
    updated_label: str = ""
    data_basis_note: str = ""
    is_weekend_basis: bool = False


@dataclass(frozen=True, slots=True)
class EquityCurveData:
    title: str
    subtitle: str
    labels: tuple[str, ...]
    values: tuple[float, ...]
    unit: str = "₽"
    summary_stats: tuple[tuple[str, str], ...] = ()
    best_line: str = ""
    worst_line: str = ""


def build_sector_heatmap(
    moex_prices: Mapping[str, Mapping[str, float]],
    *,
    session_label: str = "MOEX",
    max_per_sector: int = 8,
    updated_label: str = "",
) -> SectorHeatmapData:
    """Group live market:moex:prices into balanced sectors for mobile PNG rendering."""
    filtered_prices = filter_front_month_forts_prices(filter_moex_session_prices(moex_prices))
    grouped: dict[str, list[HeatmapTile]] = {
        "Финансы": [],
        "Нефтегаз": [],
        "Металлы": [],
        "IT и ритейл": [],
        "Энергетика и пром.": [],
        "Фьючерсы": [],
    }
    all_tiles: list[HeatmapTile] = []
    seen_base: set[str] = set()

    for inst, rec in sorted(filtered_prices.items()):
        last = float(rec.get("last") or 0.0)
        if last <= 0:
            continue
        chg = float(rec.get("change_pct") or 0.0)
        parts = inst.upper().split("_")
        ticker = parts[0]
        cls = parts[1] if len(parts) > 1 else ""
        if ticker in seen_base:
            continue
        seen_base.add(ticker)
        if cls == "SPBFUT":
            sector = "Фьючерсы"
        else:
            sector = SECTOR_MAP.get(ticker, "Энергетика и пром.")
        tile = HeatmapTile(ticker=ticker, sector=sector, price=last, change_pct=chg)
        grouped[sector].append(tile)
        all_tiles.append(tile)

    sectors_out: list[tuple[str, tuple[HeatmapTile, ...]]] = []
    for name in ("Финансы", "Нефтегаз", "Металлы", "IT и ритейл", "Энергетика и пром.", "Фьючерсы"):
        tiles = sorted(grouped[name], key=lambda t: abs(t.change_pct), reverse=True)[:max_per_sector]
        if tiles:
            sectors_out.append((name, tuple(tiles)))

    adv = sum(1 for t in all_tiles if t.change_pct > 0.05)
    dec = sum(1 for t in all_tiles if t.change_pct < -0.05)
    gainers = tuple(sorted(all_tiles, key=lambda t: t.change_pct, reverse=True)[:3])
    losers = tuple(sorted(all_tiles, key=lambda t: t.change_pct)[:3])
    return SectorHeatmapData(
        sectors=tuple(sectors_out),
        total_instruments=len(all_tiles),
        advancing=adv,
        declining=dec,
        top_gainers=gainers,
        top_losers=losers,
        session_label=session_label,
        updated_label=updated_label,
    )


def compute_market_pulse_data(
    *,
    session_label: str,
    imoex_change_pct: float | None = None,
    rub_change_pct: float | None = None,
    breadth_ratio: float | None = None,
    brent_change_pct: float | None = None,
    gold_change_pct: float | None = None,
    news_sentiments: Sequence[str] = (),
    top_headline: str = "",
    updated_label: str = "",
    is_weekend: bool = False,
    data_basis_note: str = "",
) -> MarketPulseCardData:
    """Deterministic 0..100 MOEX Market Mood Index with playful persona and discipline tip."""
    score = 50.0
    if imoex_change_pct is not None:
        score += max(-22.0, min(22.0, imoex_change_pct * 8.0))
    if breadth_ratio is not None:
        score += (max(0.0, min(1.0, breadth_ratio)) - 0.5) * 32.0
    if brent_change_pct is not None:
        score += max(-6.0, min(6.0, brent_change_pct * 1.5))
    if gold_change_pct is not None and gold_change_pct > 1.5:
        score -= 2.0
    pos_n = sum(1 for s in news_sentiments if s == "POSITIVE")
    neg_n = sum(1 for s in news_sentiments if s == "NEGATIVE")
    if pos_n + neg_n > 0:
        score += ((pos_n - neg_n) / (pos_n + neg_n)) * 10.0

    final = max(0, min(100, round(score)))
    if final <= 22:
        mood, persona = "Крайний страх", "Охота за стопами и паника"
        tip = "Не ловите падающие ножи — снижайте лот и ждите подтверждения."
    elif final <= 40:
        mood, persona = "Осторожность", "Продавцы давят на рынок"
        tip = "Приоритет — короткие цели, жёсткий стоп и проверка PDL."
    elif final <= 58:
        mood, persona = "Баланс", "Сонный боковик и ложные выносы"
        tip = "Лучше работать от границ диапазона, не догонять пробои."
    elif final <= 78:
        mood, persona = "Оптимизм", "Уверенный покупательский импульс"
        tip = "Следите за перегревом у PDH и фиксируйте часть на +1R."
    else:
        mood, persona = "Эйфория", "Жадность и разгон на эмоциях"
        tip = "Остерегайтесь ловушек наверху — переносите стоп в безубыток."

    if is_weekend:
        persona = f"Выходной тонкий рынок · {persona.lower()}"
        tip = "Планки ±3% и узкий стакан: избегайте рыночных заявок крупным лотом."

    return MarketPulseCardData(
        score=final,
        mood_label=mood,
        persona_title=persona,
        discipline_tip=tip,
        session_label=session_label,
        imoex_change_pct=imoex_change_pct,
        rub_change_pct=rub_change_pct,
        breadth_pct=round(breadth_ratio * 100.0, 0) if breadth_ratio is not None else None,
        brent_change_pct=brent_change_pct,
        gold_change_pct=gold_change_pct,
        news_positive=pos_n,
        news_negative=neg_n,
        top_headline=truncate_text_ellipsis(top_headline, 96),
        updated_label=updated_label,
        data_basis_note=data_basis_note,
        is_weekend_basis=is_weekend,
    )


_SECTOR_KEY_TO_NAME: dict[str, str] = {
    "fin": "Финансы",
    "oil": "Нефтегаз",
    "met": "Металлы",
    "it": "IT и ритейл",
    "ind": "Энергетика и пром.",
    "fut": "Фьючерсы",
}


def _fmt_pct_2(val: float) -> str:
    """Format signed percentage with 2 decimals, avoiding negative zero."""
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def format_sector_detail_html(
    moex_prices: Mapping[str, Mapping[str, float]],
    moex_levels: Mapping[str, Mapping[str, float]],
    sector_key: str,
) -> str:
    """Format detailed Russian drill-down list for a single MOEX sector."""
    sector_name = _SECTOR_KEY_TO_NAME.get(sector_key.lower(), "")
    if not sector_name:
        return "<b>Неизвестный сектор.</b>"
    rows: list[tuple[str, float, float, float, str]] = []
    seen: set[str] = set()
    for inst, rec in sorted(filter_moex_session_prices(moex_prices).items()):
        last = float(rec.get("last") or 0.0)
        if last <= 0:
            continue
        parts = inst.upper().split("_")
        ticker = parts[0]
        cls = parts[1] if len(parts) > 1 else ""
        if ticker in seen:
            continue
        sec = "Фьючерсы" if cls == "SPBFUT" else SECTOR_MAP.get(ticker, "Энергетика и пром.")
        if sec != sector_name:
            continue
        seen.add(ticker)
        chg = float(rec.get("change_pct") or 0.0)
        chg5 = float(rec.get("change_5m_pct") or 0.0)
        lvl = moex_levels.get(inst) or {}
        pos_tag = ""
        pdh, pdl = float(lvl.get("pdh") or 0.0), float(lvl.get("pdl") or 0.0)
        if pdh > 0 and last > pdh:
            pos_tag = " [выше PDH]"
        elif pdl > 0 and last < pdl:
            pos_tag = " [ниже PDL]"
        rows.append((ticker, last, chg, chg5, pos_tag))

    if not rows:
        return f"<b>{html.escape(sector_name)}</b>\n• Нет активных котировок."
    rows.sort(key=lambda r: abs(r[2]), reverse=True)
    lines = [f"<b>Сектор: {html.escape(sector_name)} ({len(rows)} инстр.)</b>"]
    for t, last, chg, chg5, tag in rows[:18]:
        dot = "🟢" if chg >= 0.05 else ("🔴" if chg <= -0.05 else "⚪")
        m5 = f" · 5м {_fmt_pct_2(chg5)}" if abs(chg5) >= 0.05 else ""
        lines.append(f"{dot} <b>{html.escape(t)}</b>: <code>{last:g}</code> (<b>{_fmt_pct_2(chg)}</b>{m5}){tag}")
    return "\n".join(lines)


def format_movers_command_html(moex_prices: Mapping[str, Mapping[str, float]]) -> str:
    """Format instant /movers screen: top-5 gainers, top-5 losers, top-5 5-minute impulses."""
    active_prices = filter_front_month_forts_prices(filter_moex_session_prices(moex_prices))
    items: list[tuple[str, float, float, float]] = []
    seen: set[str] = set()
    for inst, rec in sorted(active_prices.items()):
        last = float(rec.get("last") or 0.0)
        if last <= 0:
            continue
        t = inst.upper().split("_")[0]
        if t in seen:
            continue
        seen.add(t)
        items.append((t, last, float(rec.get("change_pct") or 0.0), float(rec.get("change_5m_pct") or 0.0)))

    if not items:
        return "<b>Лидеры и импульсы (/movers)</b>\n• Котировки обновляются; попробуйте через минуту."

    gainers = sorted(items, key=lambda x: x[2], reverse=True)[:5]
    losers = sorted(items, key=lambda x: x[2])[:5]
    impulses = [x for x in sorted(items, key=lambda x: abs(x[3]), reverse=True) if abs(x[3]) >= 0.05][:5]

    lines = ["<b>🔥 Лидеры и импульсы MOEX (/movers)</b>"]
    lines.append("\n<b>▲ Топ-5 роста:</b>")
    for t, last, chg, _ in gainers:
        lines.append(f"• <b>{t}</b>: <code>{last:g}</code> (<b>{_fmt_pct_2(chg)}</b>)")
    lines.append("\n<b>▼ Топ-5 падения:</b>")
    for t, last, chg, _ in losers:
        lines.append(f"• <b>{t}</b>: <code>{last:g}</code> (<b>{_fmt_pct_2(chg)}</b>)")
    lines.append("\n<b>⚡ Импульсы за 5 минут:</b>")
    if impulses:
        for t, last, _, c5 in impulses:
            lines.append(f"• <b>{t}</b>: <code>{last:g}</code> ({_fmt_pct_2(c5)} за 5м)")
    else:
        lines.append("• Сейчас на рынке тихо (нет движений ≥ 0.05% за 5м).")
    return "\n".join(lines)


@dataclass(frozen=True, slots=True)
class CompareChartData:
    ticker_a: str
    ticker_b: str
    name_a: str
    name_b: str
    labels: tuple[str, ...]
    pct_a: tuple[float, ...]
    pct_b: tuple[float, ...]
    last_a: float
    last_b: float
    change_a: float
    change_b: float
    spread_pct: float
    correlation: float | None
    period_label: str = ""
    session_label: str = "MOEX"


def _pearson_corr(xs: Sequence[float], ys: Sequence[float]) -> float | None:
    import math

    n = min(len(xs), len(ys))
    if n < 4:
        return None
    mx = sum(xs[:n]) / n
    my = sum(ys[:n]) / n
    num = sum((xs[i] - mx) * (ys[i] - my) for i in range(n))
    den_x = sum((xs[i] - mx) ** 2 for i in range(n))
    den_y = sum((ys[i] - my) ** 2 for i in range(n))
    if den_x <= 1e-12 or den_y <= 1e-12:
        return None
    val = num / math.sqrt(den_x * den_y)
    return max(-1.0, min(1.0, val))


def _resample_series(vals: Sequence[float], target_n: int) -> list[float]:
    if not vals:
        return []
    if len(vals) == 1 or target_n <= 1:
        return [vals[-1]] * max(1, target_n)
    out: list[float] = []
    last_idx = len(vals) - 1
    for i in range(target_n):
        pos = (i / (target_n - 1)) * last_idx
        lo = int(pos)
        hi = min(last_idx, lo + 1)
        frac = pos - lo
        out.append(vals[lo] * (1.0 - frac) + vals[hi] * frac)
    return out


def build_compare_chart_data(
    ticker_a: str,
    points_a: Sequence[tuple[str, float]],
    ticker_b: str,
    points_b: Sequence[tuple[str, float]],
    *,
    session_label: str = "MOEX",
    period_label: str = "",
) -> CompareChartData | None:
    """Normalize two ticker price series to 0.0% start for side-by-side comparison."""
    ta = (ticker_a or "").upper().split("_")[0].strip()
    tb = (ticker_b or "").upper().split("_")[0].strip()
    clean_a = [(lbl, float(px)) for lbl, px in points_a if px and px > 0]
    clean_b = [(lbl, float(px)) for lbl, px in points_b if px and px > 0]
    if not ta or not tb or len(clean_a) < 2 or len(clean_b) < 2:
        return None

    map_a = dict(clean_a)
    map_b = dict(clean_b)
    common_keys = list(dict.fromkeys(lbl for lbl, _ in clean_a if lbl in map_b))

    if len(common_keys) >= 3:
        labels = tuple(common_keys)
        vals_a = [map_a[k] for k in common_keys]
        vals_b = [map_b[k] for k in common_keys]
        corr_ready = True
    else:
        grid_n = min(48, max(len(clean_a), len(clean_b)))
        vals_a = _resample_series([px for _, px in clean_a], grid_n)
        vals_b = _resample_series([px for _, px in clean_b], grid_n)
        labels_a = [lbl for lbl, _ in clean_a]
        labels = tuple(
            labels_a[min(len(labels_a) - 1, round((i / max(grid_n - 1, 1)) * (len(labels_a) - 1)))]
            for i in range(grid_n)
        )
        corr_ready = False

    base_a, base_b = vals_a[0], vals_b[0]
    if base_a <= 0 or base_b <= 0:
        return None
    pct_a = tuple(((v - base_a) / base_a) * 100.0 for v in vals_a)
    pct_b = tuple(((v - base_b) / base_b) * 100.0 for v in vals_b)
    chg_a = pct_a[-1]
    chg_b = pct_b[-1]
    corr = _pearson_corr(pct_a, pct_b) if corr_ready else None

    return CompareChartData(
        ticker_a=ta,
        ticker_b=tb,
        name_a=resolve_ticker_name_ru(ta),
        name_b=resolve_ticker_name_ru(tb),
        labels=labels,
        pct_a=pct_a,
        pct_b=pct_b,
        last_a=vals_a[-1],
        last_b=vals_b[-1],
        change_a=chg_a,
        change_b=chg_b,
        spread_pct=chg_a - chg_b,
        correlation=corr,
        period_label=period_label,
        session_label=session_label,
    )


@dataclass(frozen=True, slots=True)
class CorrelationMatrixData:
    tickers: tuple[str, ...]
    matrix: tuple[tuple[float | None, ...], ...]
    strongest_pair: tuple[str, str, float] | None
    weakest_pair: tuple[str, str, float] | None
    period_label: str = ""
    session_label: str = "MOEX"


def build_correlation_matrix(
    series_by_ticker: Mapping[str, Sequence[tuple[str, float]]],
    *,
    period_label: str = "",
    session_label: str = "MOEX",
    max_tickers: int = 6,
) -> CorrelationMatrixData | None:
    """Compute pairwise Pearson correlation matrix of percentage returns over aligned timestamps."""
    maps: dict[str, dict[str, float]] = {}
    ordered_tickers: list[str] = []
    for raw_t, pts in series_by_ticker.items():
        t = (raw_t or "").upper().split("_")[0].strip()
        clean = [(k, float(v)) for k, v in pts if v and v > 0]
        if not t or t in maps or len(clean) < 4:
            continue
        maps[t] = dict(clean)
        ordered_tickers.append(t)
        if len(ordered_tickers) >= max(2, min(6, max_tickers)):
            break

    if len(ordered_tickers) < 2:
        return None

    # Compute returns keyed by destination timestamp per ticker
    rets_map: dict[str, dict[str, float]] = {}
    for t in ordered_tickers:
        items = list(maps[t].items())
        r: dict[str, float] = {}
        for i in range(1, len(items)):
            prev_px = items[i - 1][1]
            cur_k, cur_px = items[i]
            if prev_px > 0:
                r[cur_k] = (cur_px - prev_px) / prev_px
        rets_map[t] = r

    n = len(ordered_tickers)
    rows: list[tuple[float | None, ...]] = []
    strongest: tuple[str, str, float] | None = None
    weakest: tuple[str, str, float] | None = None
    for i in range(n):
        ti = ordered_tickers[i]
        row: list[float | None] = []
        for j in range(n):
            if i == j:
                row.append(1.0)
                continue
            tj = ordered_tickers[j]
            common = [k for k in rets_map[ti] if k in rets_map[tj]]
            if len(common) >= 4:
                xs = [rets_map[ti][k] for k in common]
                ys = [rets_map[tj][k] for k in common]
                corr = _pearson_corr(xs, ys)
            else:
                corr = None
            row.append(corr)
            if j > i and corr is not None:
                if strongest is None or corr > strongest[2]:
                    strongest = (ti, tj, corr)
                if weakest is None or corr < weakest[2]:
                    weakest = (ti, tj, corr)
        rows.append(tuple(row))

    return CorrelationMatrixData(
        tickers=tuple(ordered_tickers),
        matrix=tuple(rows),
        strongest_pair=strongest,
        weakest_pair=weakest,
        period_label=period_label,
        session_label=session_label,
    )


@dataclass(frozen=True, slots=True)
class SectorBarItem:
    name: str
    avg_change_pct: float
    advancing: int
    declining: int
    total: int
    leader_ticker: str
    leader_pct: float


@dataclass(frozen=True, slots=True)
class SectorPerformanceData:
    bars: tuple[SectorBarItem, ...]
    total_instruments: int
    session_label: str = "MOEX"
    updated_label: str = ""


def build_sector_performance(
    moex_prices: Mapping[str, Mapping[str, float]],
    *,
    session_label: str = "MOEX",
    updated_label: str = "",
) -> SectorPerformanceData | None:
    """Aggregate live market:moex:prices into sorted sector performance bars."""
    filtered_prices = filter_front_month_forts_prices(filter_moex_session_prices(moex_prices))
    grouped: dict[str, list[tuple[str, float]]] = {}
    seen: set[str] = set()
    for inst, rec in sorted(filtered_prices.items()):
        last = float(rec.get("last") or 0.0)
        if last <= 0:
            continue
        parts = inst.upper().split("_")
        ticker = parts[0]
        cls = parts[1] if len(parts) > 1 else ""
        if not ticker or ticker in seen:
            continue
        seen.add(ticker)
        chg = float(rec.get("change_pct") or 0.0)
        sec = "Фьючерсы" if cls == "SPBFUT" else SECTOR_MAP.get(ticker, "Энергетика и пром.")
        grouped.setdefault(sec, []).append((ticker, chg))

    if not grouped:
        return None
    bars: list[SectorBarItem] = []
    for name, items in grouped.items():
        if not items:
            continue
        avg_chg = sum(c for _, c in items) / len(items)
        adv = sum(1 for _, c in items if c > 0.05)
        dec = sum(1 for _, c in items if c < -0.05)
        leader_t, leader_c = max(items, key=lambda x: x[1] if avg_chg >= 0 else -x[1])
        bars.append(
            SectorBarItem(
                name=name,
                avg_change_pct=avg_chg,
                advancing=adv,
                declining=dec,
                total=len(items),
                leader_ticker=leader_t,
                leader_pct=leader_c,
            )
        )
    bars.sort(key=lambda b: b.avg_change_pct, reverse=True)
    return SectorPerformanceData(
        bars=tuple(bars),
        total_instruments=len(seen),
        session_label=session_label,
        updated_label=updated_label,
    )


@dataclass(frozen=True, slots=True)
class MoversChartData:
    gainers: tuple[HeatmapTile, ...]
    losers: tuple[HeatmapTile, ...]
    advancing: int
    declining: int
    total_instruments: int
    session_label: str = "MOEX"
    updated_label: str = ""


def build_movers_chart_data(
    moex_prices: Mapping[str, Mapping[str, float]],
    *,
    top_n: int = 5,
    session_label: str = "MOEX",
    updated_label: str = "",
) -> MoversChartData | None:
    filtered_prices = filter_front_month_forts_prices(filter_moex_session_prices(moex_prices))
    tiles: list[HeatmapTile] = []
    seen: set[str] = set()
    for inst, rec in sorted(filtered_prices.items()):
        last = float(rec.get("last") or 0.0)
        if last <= 0:
            continue
        parts = inst.upper().split("_")
        ticker = parts[0]
        cls = parts[1] if len(parts) > 1 else ""
        if not ticker or ticker in seen:
            continue
        seen.add(ticker)
        chg = float(rec.get("change_pct") or 0.0)
        sec = "Фьючерсы" if cls == "SPBFUT" else SECTOR_MAP.get(ticker, "Энергетика и пром.")
        tiles.append(HeatmapTile(ticker=ticker, sector=sec, price=last, change_pct=chg))

    if not tiles:
        return None
    adv = sum(1 for t in tiles if t.change_pct > 0.05)
    dec = sum(1 for t in tiles if t.change_pct < -0.05)
    gainers = tuple(sorted(tiles, key=lambda t: t.change_pct, reverse=True)[:top_n])
    losers = tuple(sorted(tiles, key=lambda t: t.change_pct)[:top_n])
    return MoversChartData(
        gainers=gainers,
        losers=losers,
        advancing=adv,
        declining=dec,
        total_instruments=len(tiles),
        session_label=session_label,
        updated_label=updated_label,
    )


@dataclass(frozen=True, slots=True)
class ParityBarItem:
    label_ru: str
    global_symbol: str
    moex_ticker: str
    global_pct: float
    moex_pct: float
    lag_pct: float  # global_pct - moex_pct


@dataclass(frozen=True, slots=True)
class ParityChartData:
    items: tuple[ParityBarItem, ...]
    session_label: str = "MOEX"
    updated_label: str = ""


_PARITY_PAIRS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("GC=F", "Золото", ("GD", "PLZL")),
    ("SI=F", "Серебро", ("SV",)),
    ("BZ=F", "Нефть Brent", ("BR", "BM", "LKOH", "ROSN")),
    ("NG=F", "Природный газ", ("NG",)),
    ("PL=F", "Платина", ("PT",)),
    ("PA=F", "Палладий", ("PD", "GMKN")),
)


def build_parity_chart_data(
    global_quotes: Sequence[object],
    moex_prices: Mapping[str, Mapping[str, float]],
    *,
    session_label: str = "MOEX",
    updated_label: str = "",
) -> ParityChartData | None:
    by_sym: dict[str, float] = {}
    for q in global_quotes:
        sym = str(getattr(q, "symbol", "") or "").upper()
        chg = getattr(q, "change_pct", None)
        if getattr(q, "market_closed", False):
            continue
        if sym and chg is not None:
            by_sym[sym] = float(chg)

    active_prices = {
        k: v
        for k, v in moex_prices.items()
        if v and float(v.get("last") or 0.0) > 0
    }
    items: list[ParityBarItem] = []
    for sym, label_ru, candidates in _PARITY_PAIRS:
        if sym not in by_sym:
            continue
        g_pct = by_sym[sym]
        matched: tuple[str, float] | None = None
        for cand in candidates:
            hit = lookup_moex_record(cand, active_prices)
            if hit is not None:
                matched = (hit[0].split("_")[0], float(hit[1].get("change_pct") or 0.0))
                break
            if len(cand) == 2:
                cu = cand.upper()
                for key in sorted(active_prices):
                    ku = key.upper()
                    k_sym = ku.split("_")[0]
                    if "_SPBFUT" in ku and len(k_sym) == 4 and k_sym[:2] == cu and k_sym[2] in "FGHJKMNQUVXZ" and k_sym[3].isdigit():
                        matched = (key.split("_")[0], float(active_prices[key].get("change_pct") or 0.0))
                        break
            if matched is not None:
                break
        if matched is None:
            continue
        m_tkr, m_pct = matched
        items.append(
            ParityBarItem(
                label_ru=label_ru,
                global_symbol=sym,
                moex_ticker=m_tkr,
                global_pct=g_pct,
                moex_pct=m_pct,
                lag_pct=g_pct - m_pct,
            )
        )
    if not items:
        return None
    items.sort(key=lambda x: abs(x.lag_pct), reverse=True)
    return ParityChartData(items=tuple(items), session_label=session_label, updated_label=updated_label)


@dataclass(frozen=True, slots=True)
class CalendarCardRow:
    date_str: str
    time_msk: str
    category: str
    title_ru: str


@dataclass(frozen=True, slots=True)
class CalendarCardData:
    rows: tuple[CalendarCardRow, ...]
    session_label: str = "MOEX"
    updated_label: str = ""


def build_calendar_card_data(
    events: Sequence[object],
    *,
    session_label: str = "MOEX",
    updated_label: str = "",
    max_rows: int = 7,
) -> CalendarCardData:
    rows = [
        CalendarCardRow(
            date_str=str(getattr(ev, "event_date", "") or "")[:10],
            time_msk=str(getattr(ev, "time_msk", "") or "")[:5],
            category=str(getattr(ev, "category", "MOEX") or "MOEX").upper(),
            title_ru=truncate_text_ellipsis(str(getattr(ev, "title_ru", "") or ""), 64),
        )
        for ev in list(events)[:max_rows]
    ]
    return CalendarCardData(rows=tuple(rows), session_label=session_label, updated_label=updated_label)


@dataclass(frozen=True, slots=True)
class SpreadChartData:
    ticker_a: str
    ticker_b: str
    labels: tuple[str, ...]
    ratios: tuple[float, ...]
    last_ratio: float
    mean_ratio: float
    std_ratio: float
    z_score: float
    dev_from_mean_pct: float
    verdict_ru: str
    period_label: str = ""
    session_label: str = "MOEX"


def build_spread_chart_data(
    ticker_a: str,
    points_a: Sequence[tuple[str, float]],
    ticker_b: str,
    points_b: Sequence[tuple[str, float]],
    *,
    period_label: str = "",
    session_label: str = "MOEX",
) -> SpreadChartData | None:
    """Build pairs-trading ratio A/B and population z-score over aligned unique timestamps."""
    import math

    ta = (ticker_a or "").upper().split("_")[0].strip()
    tb = (ticker_b or "").upper().split("_")[0].strip()
    map_a = {lbl: float(px) for lbl, px in points_a if px and px > 0}
    map_b = {lbl: float(px) for lbl, px in points_b if px and px > 0}
    common = list(dict.fromkeys(lbl for lbl, _ in points_a if lbl in map_a and lbl in map_b))
    if not ta or not tb or len(common) < 4:
        return None
    ratios = tuple(map_a[k] / map_b[k] for k in common)
    mean_r = sum(ratios) / len(ratios)
    var_r = sum((r - mean_r) ** 2 for r in ratios) / len(ratios)
    std_r = math.sqrt(var_r)
    last_r = ratios[-1]
    z = (last_r - mean_r) / std_r if std_r > 1e-12 else 0.0
    dev_pct = ((last_r - mean_r) / mean_r) * 100.0 if mean_r > 0 else 0.0
    if abs(z) >= 2.0:
        verdict = "Сильное растяжение (потенциал возврата)"
    elif abs(z) >= 1.0:
        verdict = "Умеренное отклонение от среднего"
    else:
        verdict = "Пара в равновесии"
    return SpreadChartData(
        ticker_a=ta,
        ticker_b=tb,
        labels=tuple(common),
        ratios=ratios,
        last_ratio=last_r,
        mean_ratio=mean_r,
        std_ratio=std_r,
        z_score=z,
        dev_from_mean_pct=dev_pct,
        verdict_ru=verdict,
        period_label=period_label,
        session_label=session_label,
    )


@dataclass(frozen=True, slots=True)
class PairZScoreItem:
    ticker_a: str
    ticker_b: str
    last_ratio: float
    z_score: float
    dev_from_mean_pct: float


@dataclass(frozen=True, slots=True)
class TopSpreadsData:
    items: tuple[PairZScoreItem, ...]
    session_label: str = "MOEX"
    updated_label: str = ""


def build_top_spreads_data(
    pairs_series: Sequence[tuple[str, Sequence[tuple[str, float]], str, Sequence[tuple[str, float]]]],
    *,
    session_label: str = "MOEX",
    updated_label: str = "",
) -> TopSpreadsData | None:
    items: list[PairZScoreItem] = []
    for ta, pts_a, tb, pts_b in pairs_series:
        sp = build_spread_chart_data(ta, pts_a, tb, pts_b, session_label=session_label)
        if sp is None:
            continue
        items.append(
            PairZScoreItem(
                ticker_a=sp.ticker_a,
                ticker_b=sp.ticker_b,
                last_ratio=sp.last_ratio,
                z_score=sp.z_score,
                dev_from_mean_pct=sp.dev_from_mean_pct,
            )
        )
    if not items:
        return None
    items.sort(key=lambda x: abs(x.z_score), reverse=True)
    return TopSpreadsData(items=tuple(items[:6]), session_label=session_label, updated_label=updated_label)


@dataclass(frozen=True, slots=True)
class HourlyStatBucket:
    hour_msk: int
    count: int
    win_rate_pct: float
    avg_return_pct: float


@dataclass(frozen=True, slots=True)
class HourlyStatsChartData:
    buckets: tuple[HourlyStatBucket, ...]
    days: int
    total_signals: int
    best_hour: HourlyStatBucket | None
    noisiest_hour: HourlyStatBucket | None
    session_label: str = "MOEX"
    updated_label: str = ""


def build_hourly_stats_data(
    buckets: Sequence[HourlyStatBucket],
    *,
    days: int = 14,
    session_label: str = "MOEX",
    updated_label: str = "",
) -> HourlyStatsChartData | None:
    valid = sorted([b for b in buckets if b.count > 0], key=lambda x: x.hour_msk)
    if not valid:
        return None
    total_n = sum(b.count for b in valid)
    pool = [b for b in valid if b.count >= 5] or valid
    best = max(pool, key=lambda b: (b.win_rate_pct, b.avg_return_pct))
    worst = min(pool, key=lambda b: (b.win_rate_pct, b.avg_return_pct))
    return HourlyStatsChartData(
        buckets=tuple(valid),
        days=days,
        total_signals=total_n,
        best_hour=best,
        noisiest_hour=worst,
        session_label=session_label,
        updated_label=updated_label,
    )


WEEKDAY_LABELS_RU: dict[int, tuple[str, str]] = {
    1: ("Пн", "Понедельник"),
    2: ("Вт", "Вторник"),
    3: ("Ср", "Среда"),
    4: ("Чт", "Четверг"),
    5: ("Пт", "Пятница"),
    6: ("Сб", "Суббота"),
    7: ("Вс", "Воскресенье"),
}


@dataclass(frozen=True, slots=True)
class WeekdayStatBucket:
    isodow: int
    label_ru: str
    full_name_ru: str
    count: int
    win_rate_pct: float
    avg_return_pct: float


@dataclass(frozen=True, slots=True)
class WeekdayStatsChartData:
    buckets: tuple[WeekdayStatBucket, ...]
    days: int
    total_signals: int
    best_day: WeekdayStatBucket | None
    weakest_day: WeekdayStatBucket | None
    session_label: str = "MOEX"
    updated_label: str = ""


def build_weekday_stats_data(
    buckets: Sequence[WeekdayStatBucket],
    *,
    days: int = 14,
    session_label: str = "MOEX",
    updated_label: str = "",
) -> WeekdayStatsChartData | None:
    by_dow = {b.isodow: b for b in buckets if 1 <= b.isodow <= 7}
    ordered: list[WeekdayStatBucket] = []
    for dow in range(1, 8):
        short_ru, full_ru = WEEKDAY_LABELS_RU[dow]
        existing = by_dow.get(dow)
        if existing is not None:
            ordered.append(
                WeekdayStatBucket(
                    isodow=dow,
                    label_ru=short_ru,
                    full_name_ru=full_ru,
                    count=existing.count,
                    win_rate_pct=existing.win_rate_pct,
                    avg_return_pct=existing.avg_return_pct,
                )
            )
        else:
            ordered.append(
                WeekdayStatBucket(
                    isodow=dow,
                    label_ru=short_ru,
                    full_name_ru=full_ru,
                    count=0,
                    win_rate_pct=0.0,
                    avg_return_pct=0.0,
                )
            )
    total_n = sum(b.count for b in ordered)
    if total_n == 0:
        return None
    non_empty = [b for b in ordered if b.count > 0]
    pool = [b for b in non_empty if b.count >= 5] or non_empty
    moex_best_pool = (
        [b for b in non_empty if 1 <= b.isodow <= 5 and b.count >= 5]
        or [b for b in non_empty if 1 <= b.isodow <= 5 and b.count >= 3]
        or pool
    )
    best = max(moex_best_pool, key=lambda b: (b.win_rate_pct, b.avg_return_pct))
    weakest = min(pool, key=lambda b: (b.win_rate_pct, b.avg_return_pct))
    return WeekdayStatsChartData(
        buckets=tuple(ordered),
        days=days,
        total_signals=total_n,
        best_day=best,
        weakest_day=weakest,
        session_label=session_label,
        updated_label=updated_label,
    )


@dataclass(frozen=True, slots=True)
class SignalTypeBarItem:
    signal_type: str
    label_ru: str
    count: int
    win_rate_pct: float
    avg_return_pct: float


@dataclass(frozen=True, slots=True)
class SignalTypesChartData:
    items: tuple[SignalTypeBarItem, ...]
    days: int
    total_signals: int
    overall_win_rate_pct: float
    best_item: SignalTypeBarItem | None
    session_label: str = "MOEX"
    updated_label: str = ""


def build_signal_types_chart_data(
    items: Sequence[SignalTypeBarItem],
    *,
    days: int = 14,
    session_label: str = "MOEX",
    updated_label: str = "",
) -> SignalTypesChartData | None:
    valid = [x for x in items if x.count > 0]
    if not valid:
        return None
    ordered = sorted(
        valid,
        key=lambda x: (x.count >= 3, x.win_rate_pct, x.avg_return_pct, x.count),
        reverse=True,
    )[:8]
    total_n = sum(x.count for x in valid)
    overall_wr = sum(x.win_rate_pct * x.count for x in valid) / total_n
    pool = [x for x in ordered if x.count >= 5] or ordered
    best = max(pool, key=lambda x: (x.win_rate_pct, x.avg_return_pct))
    return SignalTypesChartData(
        items=tuple(ordered),
        days=days,
        total_signals=total_n,
        overall_win_rate_pct=overall_wr,
        best_item=best,
        session_label=session_label,
        updated_label=updated_label,
    )


@dataclass(frozen=True, slots=True)
class BreadthSummaryData:
    advancing: int
    declining: int
    unchanged: int
    total: int
    adv_pct: float
    dec_pct: float
    flat_pct: float
    above_pdh: int
    inside_range: int
    below_pdl: int
    levels_total: int
    median_change_pct: float
    mean_change_pct: float
    strong_up_count: int
    strong_down_count: int
    regime_label_ru: str
    session_label: str = "MOEX"
    updated_label: str = ""


def _safe_float(val: object) -> float | None:
    if val is None:
        return None
    try:
        return float(val)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def build_breadth_summary_data(
    moex_prices: dict[str, object],
    moex_levels: dict[str, object],
    *,
    session_label: str = "MOEX",
    updated_label: str = "",
) -> BreadthSummaryData | None:
    from statistics import median

    moex_prices = filter_front_month_forts_prices(filter_moex_session_prices(moex_prices or {}))
    moex_levels = filter_front_month_forts_prices(filter_moex_session_prices(moex_levels or {}))
    by_base_price: dict[str, dict[str, object]] = {}
    for key, payload in (moex_prices or {}).items():
        if not isinstance(payload, dict):
            continue
        base = str(key).upper().split("_")[0].strip()
        if not base or base in by_base_price:
            continue
        by_base_price[base] = payload

    changes: list[float] = []
    last_by_base: dict[str, float] = {}
    adv = dec = flat = strong_up = strong_down = 0
    for base, payload in by_base_price.items():
        last_val = _safe_float(payload.get("last"))
        if last_val is not None and last_val > 0:
            last_by_base[base] = last_val
        chg = _safe_float(payload.get("change_pct"))
        if chg is None:
            continue
        changes.append(chg)
        if chg > 0.05:
            adv += 1
        elif chg < -0.05:
            dec += 1
        else:
            flat += 1
        if chg >= 1.0:
            strong_up += 1
        elif chg <= -1.0:
            strong_down += 1

    total = len(changes)
    if total == 0:
        return None

    adv_pct = (adv / total) * 100.0
    dec_pct = (dec / total) * 100.0
    flat_pct = (flat / total) * 100.0
    med_chg = float(median(changes))
    mean_chg = sum(changes) / total

    seen_levels: set[str] = set()
    above_pdh = inside = below_pdl = 0
    for key, payload in (moex_levels or {}).items():
        if not isinstance(payload, dict):
            continue
        base = str(key).upper().split("_")[0].strip()
        if not base or base in seen_levels:
            continue
        pdh = _safe_float(payload.get("pdh"))
        pdl = _safe_float(payload.get("pdl"))
        last_val = last_by_base.get(base)
        if last_val is None or last_val <= 0:
            last_val = _safe_float(payload.get("last"))
        if (
            pdh is None
            or pdl is None
            or last_val is None
            or pdh <= 0
            or pdl <= 0
            or pdh <= pdl
            or last_val <= 0
        ):
            continue
        seen_levels.add(base)
        if last_val > pdh:
            above_pdh += 1
        elif last_val < pdl:
            below_pdl += 1
        else:
            inside += 1

    levels_total = above_pdh + inside + below_pdl
    if adv_pct >= 65.0:
        regime_ru = "Широкий рост рынка"
    elif adv_pct >= 52.0:
        regime_ru = "Умеренный позитив"
    elif dec_pct >= 65.0:
        regime_ru = "Широкое давление продавцов"
    elif dec_pct >= 52.0:
        regime_ru = "Умеренный негатив"
    else:
        regime_ru = "Разнонаправленный баланс"

    return BreadthSummaryData(
        advancing=adv,
        declining=dec,
        unchanged=flat,
        total=total,
        adv_pct=adv_pct,
        dec_pct=dec_pct,
        flat_pct=flat_pct,
        above_pdh=above_pdh,
        inside_range=inside,
        below_pdl=below_pdl,
        levels_total=levels_total,
        median_change_pct=med_chg,
        mean_change_pct=mean_chg,
        strong_up_count=strong_up,
        strong_down_count=strong_down,
        regime_label_ru=regime_ru,
        session_label=session_label,
        updated_label=updated_label,
    )
