"""Pure domain 6-gate automated pre-trade discipline checklist (/check <TICKER> [long|short])."""

from __future__ import annotations

import html
from dataclasses import dataclass
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.chart_models import (
    SECTOR_MAP,
    is_neo_or_crypto_instrument,
    resolve_ticker_industry_ru,
)
from tinvest_signal_engine.domain.futures_expiration import (
    tickers_refer_to_same_instrument,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from tinvest_signal_engine.domain.moex_schedule import MoexSessionClock

_FORTS_ROOTS = frozenset({
    "BR", "BM", "GD", "GL", "SV", "PT", "PD", "NG",
    "SI", "CR", "EU", "MX", "MM", "RI", "SR", "GZ",
    "NA", "W4", "CNY", "USD", "EUR", "GOLD", "RTS",
})
_FORTS_MONTH_CODES = frozenset("FGHJKMNQUVXZ")
_PERPETUAL_FORTS = frozenset({
    "IMOEXF", "USDRUBF", "CNYRUBF", "EURRUBF", "GLDRUBF",
})


_TRAILING_RU_STOPWORDS = frozenset({
    "в", "во", "на", "при", "о", "об", "по", "с", "со",
    "из", "за", "к", "ко", "от", "до", "для", "у",
    "и", "а", "но", "или", "что", "как",
})


def _truncate_words(text: str, max_len: int = 85) -> str:
    cleaned = " ".join((text or "").split())
    if len(cleaned) <= max_len:
        return cleaned
    cut = cleaned[: max_len - 1].rsplit(" ", 1)[0].rstrip(",;:-—")
    if cut:
        parts = cut.split()
        while len(parts) > 1 and parts[-1].lower().strip("«»\"'().,;:-—") in _TRAILING_RU_STOPWORDS:
            parts.pop()
        cut = " ".join(parts).rstrip(",;:-—")
    if not cut:
        cut = cleaned[: max_len - 1]
    return f"{cut}…"


def _classify_position_sector(ticker: str) -> str:
    pt = (ticker or "").upper().split("_", maxsplit=1)[0].strip()
    if is_neo_or_crypto_instrument(ticker):
        return resolve_ticker_industry_ru(ticker)
    if pt in SECTOR_MAP:
        return SECTOR_MAP[pt]
    if pt in _FORTS_ROOTS or pt in _PERPETUAL_FORTS:
        return "Фьючерсы"
    if len(pt) == 4 and pt[:2] in _FORTS_ROOTS and pt[2] in _FORTS_MONTH_CODES and pt[3].isdigit():
        return "Фьючерсы"
    return "Энергетика и пром."


def _is_forts_instrument(ticker: str, *, sector: str = "") -> bool:
    """Return True when the instrument trades on MOEX FORTS rather than TQBR."""
    return sector == "Фьючерсы" or _classify_position_sector(ticker) == "Фьючерсы"


def _fmt_level_price(val: float) -> str:
    """Format price level with space-separated thousands matching visual card headers."""
    if abs(val) >= 10:
        return f"{val:,.2f}".replace(",", " ")
    trimmed = f"{val:.4f}".rstrip("0").rstrip(".")
    return trimmed if "." in trimmed else f"{val:.2f}"


def _ru_positions_word(count: int) -> str:
    """Return Russian plural form for position count."""
    n = abs(count)
    if n % 10 == 1 and n % 100 != 11:
        return "позиция"
    if 2 <= n % 10 <= 4 and not (12 <= n % 100 <= 14):
        return "позиции"
    return "позиций"


@dataclass(frozen=True, slots=True)
class ChecklistGate:
    status: str  # "pass" | "warn" | "fail"
    title: str
    detail: str


@dataclass(frozen=True, slots=True)
class PretradeChecklistResult:
    ticker: str
    side: str  # "long" | "short"
    score: int
    max_score: int
    verdict: str
    gates: tuple[ChecklistGate, ...]


def format_check_usage_html() -> str:
    return (
        "<b>Предторговый чек-лист (/check)</b>\n"
        "• <code>/check SBER long</code> — проверка 6 фильтров риска перед покупкой\n"
        "• <code>/check GDH7 short</code> — проверка перед продажей (фьючерсы и акции)"
    )


def evaluate_pretrade_checklist(
    *,
    ticker: str,
    side: str,
    last_price: float,
    pdh: float | None,
    pdl: float | None,
    clock: MoexSessionClock,
    risk_rub: float | None,
    open_positions: Sequence[object],
    sector: str,
    anti_tilt_warning: str | None,
    recent_news: Sequence[tuple[str, str]],
) -> PretradeChecklistResult:
    t_clean = (ticker or "").upper().split("_")[0].strip()
    s_norm = "short" if (side or "").lower().strip() in {"short", "sell", "s", "шорт", "вниз"} else "long"
    gates: list[ChecklistGate] = []

    # 1. Session liquidity gate (TQBR stocks vs FORTS futures)
    is_forts = _is_forts_instrument(t_clean, sector=sector)
    session_title = "Сессия FORTS" if is_forts else "Сессия MOEX"
    session_status = clock.forts_status if is_forts else clock.tqbr_status
    st = session_status.lower()
    if "основная" in st:
        gates.append(ChecklistGate("pass", session_title, "Основная сессия — высокая ликвидность и узкие спреды"))
    elif "утренняя" in st or "вечерняя" in st or "выходная" in st:
        gates.append(ChecklistGate("warn", session_title, f"{session_status} — снижайте лот и используйте лимитные заявки"))
    else:
        gates.append(ChecklistGate("fail", session_title, f"{session_status} — неподходящее время для входа"))

    # 2. Risk limit gate
    if risk_rub is not None and risk_rub > 0:
        r_str = f"{risk_rub:,.0f}".replace(",", " ")
        gates.append(ChecklistGate("pass", "Лимит риска", f"Задан риск на сделку: {r_str} ₽"))
    else:
        gates.append(ChecklistGate("warn", "Лимит риска", "Не задан лимит — установите через /risk 10000"))

    # 3. Anti-tilt gate
    if anti_tilt_warning:
        gates.append(ChecklistGate("fail", "Анти-тильт", "Серия убытков в /journal — нужна пауза"))
    else:
        gates.append(ChecklistGate("pass", "Анти-тильт", "Эмоциональный риск по дневнику не выявлен"))

    # 4. Duplicate / sector concentration gate
    opposite = False
    same_ticker = False
    same_sector_n = 0
    for pos in open_positions:
        pt = str(getattr(pos, "ticker", "") or "").upper()
        ps = str(getattr(pos, "side", "") or "").lower()
        if pt == t_clean or tickers_refer_to_same_instrument(pt, t_clean):
            if ps and ps != s_norm:
                opposite = True
            else:
                same_ticker = True
        p_sec = _classify_position_sector(pt)
        if sector and p_sec == sector:
            same_sector_n += 1
    if opposite:
        gates.append(ChecklistGate("fail", "Концентрация", f"Уже открыта противоположная позиция по {t_clean}"))
    elif same_ticker:
        gates.append(ChecklistGate("warn", "Концентрация", f"Позиция по {t_clean} уже есть — риск усреднения"))
    elif same_sector_n >= 2:
        gates.append(ChecklistGate("warn", "Концентрация", f"Уже {same_sector_n} {_ru_positions_word(same_sector_n)} в секторе «{sector}»"))
    else:
        gates.append(ChecklistGate("pass", "Концентрация", "Нет конфликта позиций и перекоса по сектору"))

    # 5. PDH / PDL room-to-move gate
    if last_price > 0 and pdh is not None and pdl is not None and pdh > pdl > 0:
        if s_norm == "long":
            dist_to_pdh = ((pdh - last_price) / last_price) * 100.0
            if 0.0 <= dist_to_pdh < 0.35:
                gates.append(ChecklistGate("warn", "Уровни PDH/PDL", f"Цена впритык под PDH {_fmt_level_price(pdh)} (запас {dist_to_pdh:.2f}%)"))
            elif last_price > pdh:
                gates.append(ChecklistGate("pass", "Уровни PDH/PDL", f"Пробой выше PDH {_fmt_level_price(pdh)} — закрепление по тренду"))
            else:
                gates.append(ChecklistGate("pass", "Уровни PDH/PDL", f"Запас до PDH {_fmt_level_price(pdh)}: +{dist_to_pdh:.2f}%"))
        else:
            dist_to_pdl = ((last_price - pdl) / last_price) * 100.0
            if 0.0 <= dist_to_pdl < 0.35:
                gates.append(ChecklistGate("warn", "Уровни PDH/PDL", f"Цена впритык над PDL {_fmt_level_price(pdl)} (запас {dist_to_pdl:.2f}%)"))
            elif last_price < pdl:
                gates.append(ChecklistGate("pass", "Уровни PDH/PDL", f"Пробой ниже PDL {_fmt_level_price(pdl)} — движение вниз"))
            else:
                gates.append(ChecklistGate("pass", "Уровни PDH/PDL", f"Запас до PDL {_fmt_level_price(pdl)}: -{dist_to_pdl:.2f}%"))
    else:
        gates.append(ChecklistGate("pass", "Уровни PDH/PDL", "Уровни пред. сессии ещё формируются"))

    # 6. Conflicting / supporting news sentiment gate
    conflict = next(
        (
            title for sent, title in recent_news
            if (s_norm == "long" and (sent or "").upper() == "NEGATIVE")
            or (s_norm == "short" and (sent or "").upper() == "POSITIVE")
        ),
        None,
    )
    support = next(
        (
            title for sent, title in recent_news
            if (s_norm == "long" and (sent or "").upper() == "POSITIVE")
            or (s_norm == "short" and (sent or "").upper() == "NEGATIVE")
        ),
        None,
    )
    if conflict:
        gates.append(ChecklistGate("warn", "Новостной фон", f"Конфликтная новость: {_truncate_words(conflict, 85)}"))
    elif support:
        gates.append(ChecklistGate("pass", "Новостной фон", f"Поддержка фона: {_truncate_words(support, 85)}"))
    else:
        gates.append(ChecklistGate("pass", "Новостной фон", "Противоречащих новостей не найдено"))

    score = sum(1 for g in gates if g.status == "pass")
    has_fail = any(g.status == "fail" for g in gates)
    if not has_fail and score >= 5:
        verdict = "✅ Условия благоприятные — можно работать по плану"
    elif not has_fail and score >= 3:
        verdict = "⚠️ Осторожный вход — снизьте объём и держите жёсткий стоп"
    else:
        verdict = "⛔ Высокий риск ошибки — лучше пропустить или дождаться лучшей фазы"

    return PretradeChecklistResult(
        ticker=t_clean,
        side=s_norm,
        score=score,
        max_score=len(gates),
        verdict=verdict,
        gates=tuple(gates),
    )


def format_pretrade_checklist_html(res: PretradeChecklistResult) -> str:
    side_ru = "ЛОНГ" if res.side == "long" else "ШОРТ"
    lines = [
        f"<b>🛡 Чек-лист · {html.escape(res.ticker)} ({side_ru})</b> · {res.score}/{res.max_score}",
        "",
    ]
    for g in res.gates:
        icon = "✅" if g.status == "pass" else ("⚠️" if g.status == "warn" else "⛔")
        lines.append(f"{icon} <b>{html.escape(g.title)}:</b> {html.escape(g.detail)}")
    lines.append(f"\n<b>Вердикт:</b> {html.escape(res.verdict)}")
    return "\n".join(lines)
