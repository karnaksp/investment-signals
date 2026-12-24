"""MOEX FORTS quarterly futures expiration countdown & rollover guide (0 LLM tokens)."""

from __future__ import annotations

import html
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING, TypeVar

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

_QUARTERLY_MONTHS: tuple[tuple[int, str, str], ...] = (
    (3, "H", "Март"),
    (6, "M", "Июнь"),
    (9, "U", "Сентябрь"),
    (12, "Z", "Декабрь"),
)
_EXAMPLE_ROOTS: tuple[str, ...] = ("Si", "RI", "MX", "SR", "GZ")
_MONTHLY_FORTS_ROOTS: frozenset[str] = frozenset({"BR", "BM", "NG", "W4"})
_QUARTER_CODE_TO_MONTH: dict[str, int] = {"H": 3, "M": 6, "U": 9, "Z": 12}
_KNOWN_QUARTERLY_ROOTS: frozenset[str] = frozenset(
    {
        "SI",
        "EU",
        "CR",
        "RI",
        "MX",
        "SR",
        "GZ",
        "GD",
        "SV",
        "PT",
        "PD",
        "NA",
        "GL",
        "LK",
        "RN",
        "VB",
        "GK",
        "MN",
        "YN",
        "OZ",
        "TN",
        "AF",
        "AL",
        "CH",
        "NV",
        "PL",
    }
)


def is_expired_quarterly_forts_contract(symbol: str, *, today: date) -> bool:
    """Return True if symbol is a MOEX quarterly FORTS contract expired strictly before ``today``.

    Monthly commodity roots (BR, BM, NG, W4) are always excluded (return False),
    and contracts expiring on ``today`` itself remain active (return False).
    When ``_SPBFUT`` is omitted, only known 2-letter quarterly roots are matched.
    """
    raw = str(symbol or "").strip().upper()
    if not raw:
        return False
    is_spbfut = "_SPBFUT" in raw
    sym = raw.split("_")[0]
    if len(sym) != 4 or sym[2] not in _QUARTER_CODE_TO_MONTH or not sym[3].isdigit():
        return False
    root = sym[:2]
    if root in _MONTHLY_FORTS_ROOTS:
        return False
    if not is_spbfut and root not in _KNOWN_QUARTERLY_ROOTS:
        return False
    decade = (today.year // 10) * 10
    digit = int(sym[3])
    year = min((decade - 10 + digit, decade + digit, decade + 10 + digit), key=lambda y: abs(y - today.year))
    month = _QUARTER_CODE_TO_MONTH[sym[2]]
    return third_thursday(year, month) < today


_TICKER_RESOLVE_ALIASES: dict[str, str] = {
    "USD": "SI",
    "USDRUB": "SI",
    "CNY": "CR",
    "EUR": "EU",
    "IMOEX": "MX",
    "RTS": "RI",
    "BRENT": "BM",
    "OIL": "BM",
    "GOLD": "GD",
    "XAU": "GD",
    "GLD": "GL",
    "SILVER": "SV",
    "GAS": "NG",
    "YNDX": "YDEX",
    "TCSG": "T",
    "FIVE": "X5",
    "HHRU": "HEAD",
}
_MONTH_ORDER: dict[str, int] = {
    "F": 1, "G": 2, "H": 3, "J": 4, "K": 5, "M": 6,
    "N": 7, "Q": 8, "U": 9, "V": 10, "X": 11, "Z": 12,
}
_NUM_TO_MONTH_CODE: dict[int, str] = {v: k for k, v in _MONTH_ORDER.items()}
_FALLBACK_FUTURES_ROOTS: frozenset[str] = _KNOWN_QUARTERLY_ROOTS | _MONTHLY_FORTS_ROOTS


def _contract_expiry_key(sym: str, *, ref_day: date) -> tuple[int, int]:
    """Chronological (year, month) key for a 4-char FORTS contract code."""
    s = sym.upper()
    if len(s) != 4 or s[2] not in _MONTH_ORDER or not s[3].isdigit():
        return (9999, 99)
    decade = (ref_day.year // 10) * 10
    digit = int(s[3])
    year = min(
        (decade - 10 + digit, decade + digit, decade + 10 + digit),
        key=lambda y: abs(y - ref_day.year),
    )
    if s[2] in _QUARTER_CODE_TO_MONTH and year < ref_day.year - 1:
        year += 10
    return (year, _MONTH_ORDER[s[2]])


_RUSSIAN_TICKER_ALIASES: dict[str, str] = {
    "СБЕР": "SBER",
    "СБЕРБАНК": "SBER",
    "СБЕРПРЕФ": "SBERP",
    "ГАЗПРОМ": "GAZP",
    "ЛУКОЙЛ": "LKOH",
    "РОСНЕФТЬ": "ROSN",
    "ЯНДЕКС": "YDEX",
    "ТБАНК": "T",
    "ТИНЬКОФФ": "T",
    "ПОЛЮС": "PLZL",
    "НОРНИКЕЛЬ": "GMKN",
    "ГМК": "GMKN",
    "ВТБ": "VTBR",
    "ОЗОН": "OZON",
    "НОВАТЭК": "NVTK",
    "ТАТНЕФТЬ": "TATN",
    "СУРГУТ": "SNGS",
    "СУРГУТНЕФТЕГАЗ": "SNGS",
    "МАГНИТ": "MGNT",
    "СЕВЕРСТАЛЬ": "CHMF",
    "НЛМК": "NLMK",
    "МТС": "MTSS",
    "АЭРОФЛОТ": "AFLT",
    "АЛРОСА": "ALRS",
    "ФОСАГРО": "PHOR",
    "МЕЧЕЛ": "MTLR",
    "ПИК": "PIKK",
    "САМОЛЕТ": "SMLT",
    "САМОЛЁТ": "SMLT",
    "ЗОЛОТО": "GD",
    "СЕРЕБРО": "SV",
    "ПЛАТИНА": "PT",
    "ПАЛЛАДИЙ": "PD",
    "НЕФТЬ": "BM",
    "БРЕНТ": "BM",
    "ГАЗ": "NG",
    "ПШЕНИЦА": "W4",
    "ДОЛЛАР": "SI",
    "БАКС": "SI",
    "СИШКА": "SI",
    "ЮАНЬ": "CR",
    "ЕВРО": "EU",
    "ИНДЕКС": "MX",
    "ММВБ": "MX",
    "МОСБИРЖА": "MX",
    "РТС": "RI",
    "НАСДАК": "NA",
    "БИТКОИН": "BTCUSDPERPA",
    "БИТОК": "BTCUSDPERPA",
    "BTC": "BTCUSDPERPA",
    "ЭФИР": "ETHUSDPERPA",
    "ЭФИРИУМ": "ETHUSDPERPA",
    "ETH": "ETHUSDPERPA",
    "СОЛАНА": "SOLUSDPERPA",
    "SOL": "SOLUSDPERPA",
}


def normalize_user_ticker_query(raw: str | None) -> str:
    """Normalize user-entered Russian/Latin ticker names into canonical MOEX codes."""
    text = str(raw or "").strip().upper()
    if not text:
        return ""
    text = text.lstrip("$#").replace("Ё", "Е")
    if "_" in text:
        return text
    if text in _RUSSIAN_TICKER_ALIASES:
        return _RUSSIAN_TICKER_ALIASES[text]
    compact = text.replace("-", "").replace(" ", "")
    if compact in _RUSSIAN_TICKER_ALIASES:
        return _RUSSIAN_TICKER_ALIASES[compact]
    return _TICKER_RESOLVE_ALIASES.get(text, text)


def resolve_front_month_instrument(
    ticker: str,
    *,
    available_keys: Iterable[str] = (),
    today: date | None = None,
) -> str:
    """Resolve user ticker or alias to an active MOEX instrument_id (rollover-proof)."""
    ref_day = today or (datetime.now(tz=UTC) + timedelta(hours=3)).date()
    raw = str(ticker or "").strip().upper()
    if not raw:
        return ""
    if "_" in raw:
        return raw
    target = normalize_user_ticker_query(raw)
    keys = tuple(str(k) for k in available_keys)
    if keys:
        candidates = (
            (target, "BM")
            if target == "BR"
            else ((target, "BR") if target == "BM" else (target,))
        )
        # Step 1: exact ticker match (preferring _TQBR, then _SPBFUT, then bare)
        for cand in candidates:
            exact = [k for k in keys if k.upper().split("_")[0] == cand]
            if exact:
                exact.sort(
                    key=lambda k: (
                        0
                        if k.upper().endswith("_TQBR")
                        else (1 if k.upper().endswith("_SPBFUT") else 2),
                        k,
                    )
                )
                return exact[0]
        # Step 2: 2-char futures root front-month match
        for cand in candidates:
            if len(cand) != 2:
                continue
            fut = [
                k
                for k in keys
                if k.upper().endswith("_SPBFUT")
                and len(k.split("_")[0]) == 4
                and k.split("_")[0].upper().startswith(cand)
                and k.split("_")[0].upper()[2] in _MONTH_ORDER
                and k.split("_")[0].upper()[3].isdigit()
                and not is_expired_quarterly_forts_contract(k, today=ref_day)
            ]
            if fut:
                fut.sort(key=lambda k: (_contract_expiry_key(k.split("_")[0].upper(), ref_day=ref_day), k))
                return fut[0]

    # Calendar-based fallback when available_keys is empty or unmatched
    if target == "BR":
        target = "BM"
    if len(target) == 2 and target in _MONTHLY_FORTS_ROOTS:
        if target == "BM":
            m = ref_day.month + 1
            y = ref_day.year + (1 if m > 12 else 0)
            m = 1 if m > 12 else m
        elif ref_day.day <= 25:
            m, y = ref_day.month, ref_day.year
        else:
            m = ref_day.month + 1
            y = ref_day.year + (1 if m > 12 else 0)
            m = 1 if m > 12 else m
        return f"{target}{_NUM_TO_MONTH_CODE[m]}{str(y)[-1]}_SPBFUT"
    if len(target) == 2 and target in _KNOWN_QUARTERLY_ROOTS:
        upcoming = upcoming_quarterly_expirations(ref_day, count=1)
        if upcoming:
            return f"{target}{upcoming[0].quarter_code}_SPBFUT"
    if (
        len(target) == 4
        and target[:2] in _FALLBACK_FUTURES_ROOTS
        and target[2] in _MONTH_ORDER
        and target[3].isdigit()
    ):
        return f"{target}_SPBFUT"
    return f"{target}_TQBR"


_T = TypeVar("_T")


def lookup_moex_record(
    ticker: str,
    mapping: Mapping[str, _T],
    *,
    today: date | None = None,
) -> tuple[str, _T] | None:
    """Resolve ticker/contract/alias against a Redis MOEX mapping (exact -> CI -> front-month)."""
    raw = str(ticker or "").strip()
    if not raw or not mapping:
        return None
    t = normalize_user_ticker_query(raw)
    for key in (raw, t, f"{t}_TQBR", f"{t}_SPBFUT"):
        if key in mapping:
            return key, mapping[key]
    exact_ci = [
        k
        for k in mapping
        if k.upper() == t or k.upper().split("_")[0] == t
    ]
    if exact_ci:
        exact_ci.sort(
            key=lambda k: (
                0
                if k.upper().endswith("_TQBR")
                else (1 if k.upper().endswith("_SPBFUT") else 2),
                k,
            )
        )
        best = exact_ci[0]
        return best, mapping[best]
    cand = resolve_front_month_instrument(t, available_keys=mapping, today=today)
    if cand and cand in mapping:
        return cand, mapping[cand]
    return None


def _forts_root(sym: str) -> str | None:
    """Return 2-letter FORTS root for a root code or 4-char contract code."""
    if len(sym) == 2 and sym in _FALLBACK_FUTURES_ROOTS:
        return sym
    if (
        len(sym) == 4
        and sym[:2] in _FALLBACK_FUTURES_ROOTS
        and sym[2] in _MONTH_ORDER
        and sym[3].isdigit()
    ):
        return sym[:2]
    return None


def tickers_refer_to_same_instrument(a: str, b: str) -> bool:
    """Return True if two tickers/aliases refer to the same MOEX instrument or root/contract pair.

    Distinct 4-char expirations of the same root (e.g. BMF7 vs BMG7) return False.
    Equities with different share classes (e.g. SBER vs SBERP) return False.
    """
    na = str(a or "").strip().upper().split("_", 1)[0]
    nb = str(b or "").strip().upper().split("_", 1)[0]
    if not na or not nb:
        return False
    na = _TICKER_RESOLVE_ALIASES.get(na, na)
    nb = _TICKER_RESOLVE_ALIASES.get(nb, nb)
    if na == nb:
        return True
    ra = _forts_root(na)
    rb = _forts_root(nb)
    if ra is not None and rb is not None:
        ca = "BM" if ra == "BR" else ra
        cb = "BM" if rb == "BR" else rb
        if ca == cb and (len(na) == 2 or len(nb) == 2):
            return True
    return False


def filter_front_month_forts_prices(
    moex_prices: Mapping[str, _T],
    *,
    today: date | None = None,
) -> dict[str, _T]:
    """Keep all non-FORTS entries plus only the single nearest active front-month contract per root."""
    ref_day = today or (datetime.now(tz=UTC) + timedelta(hours=3)).date()
    result: dict[str, _T] = {}
    forts_by_root: dict[str, list[tuple[tuple[bool, tuple[int, int], str], str]]] = {}

    for key, val in moex_prices.items():
        ku = key.upper()
        if ku.endswith("_SPBFUT"):
            sym = ku.split("_", 1)[0]
            if len(sym) == 4 and sym[2] in _MONTH_ORDER and sym[3].isdigit():
                root = sym[:2]
                sort_key = (
                    is_expired_quarterly_forts_contract(ku, today=ref_day),
                    _contract_expiry_key(sym, ref_day=ref_day),
                    key,
                )
                forts_by_root.setdefault(root, []).append((sort_key, key))
                continue
        result[key] = val

    for items in forts_by_root.values():
        items.sort(key=lambda item: item[0])
        best_key = items[0][1]
        result[best_key] = moex_prices[best_key]

    return result


@dataclass(frozen=True, slots=True)
class FuturesExpirationItem:
    quarter_code: str
    month_code: str
    month_name_ru: str
    expiration_date: date
    days_left: int
    is_rollover_window: bool
    examples: tuple[str, ...]


def third_thursday(year: int, month: int) -> date:
    """Return the third Thursday of the given year and month."""
    first = date(year, month, 1)
    days_to_thu = (3 - first.weekday()) % 7
    return first + timedelta(days=days_to_thu + 14)


def upcoming_quarterly_expirations(
    today: date,
    *,
    count: int = 4,
) -> tuple[FuturesExpirationItem, ...]:
    """Return the next ``count`` MOEX quarterly FORTS expiration dates."""
    if count <= 0:
        return ()
    items: list[FuturesExpirationItem] = []
    for year in range(today.year, today.year + 3):
        for month, code, month_name_ru in _QUARTERLY_MONTHS:
            exp_date = third_thursday(year, month)
            if exp_date < today:
                continue
            year_digit = str(exp_date.year)[-1]
            quarter_code = f"{code}{year_digit}"
            days_left = (exp_date - today).days
            items.append(
                FuturesExpirationItem(
                    quarter_code=quarter_code,
                    month_code=code,
                    month_name_ru=month_name_ru,
                    expiration_date=exp_date,
                    days_left=days_left,
                    is_rollover_window=(0 <= days_left <= 7),
                    examples=tuple(f"{root}{quarter_code}" for root in _EXAMPLE_ROOTS),
                )
            )
            if len(items) >= count:
                return tuple(items)
    return tuple(items)


def _first_business_day_local(year: int, month: int) -> date:
    from tinvest_signal_engine.domain.market_regime import MOEX_HOLIDAY_DATES

    d = date(year, month, 1)
    while d.weekday() >= 5 or d in MOEX_HOLIDAY_DATES:
        d += timedelta(days=1)
    return d


def _last_weekday_before_month_end(year: int, month: int, day_hint: int = 28) -> date:
    from tinvest_signal_engine.domain.market_regime import MOEX_HOLIDAY_DATES

    d = date(year, month, min(28, day_hint))
    while d.weekday() >= 5 or d in MOEX_HOLIDAY_DATES:
        d -= timedelta(days=1)
    return d


def upcoming_monthly_expirations(
    today: date,
    *,
    count: int = 3,
) -> tuple[FuturesExpirationItem, ...]:
    """Return upcoming monthly commodity FORTS expirations (Brent BR/BM, Gas NG)."""
    if count <= 0:
        return ()
    month_names = (
        "", "Янв", "Фев", "Мар", "Апр", "Май", "Июн",
        "Июл", "Авг", "Сен", "Окт", "Ноя", "Дек",
    )
    items: list[FuturesExpirationItem] = []
    for offset in range(6):
        m = today.month + offset
        y = today.year + (m - 1) // 12
        m = (m - 1) % 12 + 1
        code = f"{_NUM_TO_MONTH_CODE[m]}{str(y)[-1]}"
        # Brent (BM/BR): 1st business day of delivery month
        b_exp = _first_business_day_local(y, m)
        if b_exp >= today:
            days = (b_exp - today).days
            items.append(
                FuturesExpirationItem(
                    quarter_code=f"BM{code}",
                    month_code=_NUM_TO_MONTH_CODE[m],
                    month_name_ru=f"Brent · {month_names[m]}",
                    expiration_date=b_exp,
                    days_left=days,
                    is_rollover_window=(0 <= days <= 7),
                    examples=(f"BM{code}", f"BR{code}"),
                )
            )
        # Natural Gas (NG): last weekday around 28th of contract month
        ng_exp = _last_weekday_before_month_end(y, m, day_hint=28)
        if ng_exp >= today:
            days = (ng_exp - today).days
            items.append(
                FuturesExpirationItem(
                    quarter_code=f"NG{code}",
                    month_code=_NUM_TO_MONTH_CODE[m],
                    month_name_ru=f"Газ NG · {month_names[m]}",
                    expiration_date=ng_exp,
                    days_left=days,
                    is_rollover_window=(0 <= days <= 7),
                    examples=(f"NG{code}",),
                )
            )
    items.sort(key=lambda it: (it.expiration_date, it.quarter_code))
    return tuple(items[:count])


def upcoming_all_expirations(
    today: date,
    *,
    count: int = 6,
) -> tuple[FuturesExpirationItem, ...]:
    """Merge upcoming monthly commodity and quarterly FORTS expirations chronologically."""
    merged = [
        *upcoming_monthly_expirations(today, count=4),
        *upcoming_quarterly_expirations(today, count=4),
    ]
    merged.sort(key=lambda it: (it.expiration_date, it.quarter_code))
    return tuple(merged[: max(1, count)])


def _format_days_left(days_left: int) -> str:
    if days_left <= 0:
        return "сегодня!"
    return f"через {days_left} дн."


def format_futures_expiration_html(today: date | None = None) -> str:
    """Format MOEX FORTS quarterly expiration countdown in Telegram HTML."""
    ref_day = today or (datetime.now(tz=UTC) + timedelta(hours=3)).date()
    items = upcoming_quarterly_expirations(ref_day, count=4)
    lines = ["📅 <b>Экспирация фьючерсов MOEX FORTS</b>"]

    if items and items[0].is_rollover_window:
        lines.append(
            "⚠️ <b>Идёт окно перекладки:</b> ликвидность перетекает в следующий контракт."
        )

    lines.append("")
    for idx, item in enumerate(items):
        date_str = item.expiration_date.strftime("%d.%m.%Y")
        prefix = "▶️" if idx == 0 else "•"
        examples_str = ", ".join(item.examples)
        lines.append(
            f"{prefix} <b>{html.escape(item.month_name_ru)} ({html.escape(item.quarter_code)})</b> — "
            f"<code>{date_str}</code> ({_format_days_left(item.days_left)})\n"
            f"   <i>Контракты: {html.escape(examples_str)}</i>"
        )

    lines.append("")
    lines.append(
        "<i>Буквы кварталов: H март · M июнь · U сентябрь · Z декабрь (3-й четверг месяца).</i>\n"
        "<i>Сырьевые контракты BR (Brent) и NG (природный газ) экспирируются ежемесячно в конце месяца.</i>"
    )
    return "\n".join(lines)
