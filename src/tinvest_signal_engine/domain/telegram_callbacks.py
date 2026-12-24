"""Pure domain protocol for compact Telegram inline keyboards and callback_data (<=64 bytes)."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

_TICKER_RE = re.compile(r"^[A-Z0-9._-]{1,16}$")


def _clean_ticker(ticker: str) -> str:
    raw = (ticker or "").upper().split("_")[0].strip()
    cleaned = re.sub(r"[^A-Z0-9._-]", "", raw)[:16]
    return cleaned if _TICKER_RE.match(cleaned) else ""


def _clip_cb(data: str) -> str:
    raw = data.encode("utf-8")
    if len(raw) <= 64:
        return data
    return raw[:64].decode("utf-8", errors="ignore")


SIGNAL_FEEDBACK_ACTIONS: tuple[tuple[str, str], ...] = (
    ("take", "👍 Взял"),
    ("watch", "👀 Слежу"),
    ("noise", "👎 Шум"),
)
SIGNAL_FEEDBACK_LABELS: dict[str, str] = dict(SIGNAL_FEEDBACK_ACTIONS)


@dataclass(frozen=True, slots=True)
class CallbackAction:
    kind: str  # nav | sig | alert | note | crv | win | news | sec | cmp | spd | quiz | plan
    action: str
    arg1: str = ""
    arg2: str = ""


_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,24}$")


def parse_callback_data(raw: str | None) -> CallbackAction | None:
    text = (raw or "").strip()
    if not text or len(text.encode("utf-8")) > 64:
        return None
    parts = text.split(":")
    head = parts[0]
    if head == "nav" and len(parts) == 2:
        return CallbackAction(kind="nav", action=parts[1])
    if head == "sig":
        if len(parts) == 3 and parts[1] in {"chart", "watch", "ask", "pivot", "atr", "debrief"}:
            sig_ticker = _clean_ticker(parts[2])
            if sig_ticker:
                return CallbackAction(kind="sig", action=parts[1], arg1=sig_ticker)
            return None
        if len(parts) == 4 and parts[1] == "tf" and parts[2] in {"4h", "1d", "3d", "7d"}:
            tf_ticker = _clean_ticker(parts[3])
            if tf_ticker:
                return CallbackAction(kind="sig", action="tf", arg1=parts[2], arg2=tf_ticker)
            return None
        if len(parts) == 4 and parts[1] == "gtf" and parts[2] in {"1d", "3d", "7d"}:
            tf_ticker = _clean_ticker(parts[3])
            if tf_ticker:
                return CallbackAction(kind="sig", action="gtf", arg1=parts[2], arg2=tf_ticker)
            return None
        if len(parts) == 4 and parts[1] == "fb" and parts[2] in SIGNAL_FEEDBACK_LABELS:
            fb_ticker = _clean_ticker(parts[3])
            if fb_ticker:
                return CallbackAction(kind="sig", action="fb", arg1=parts[2], arg2=fb_ticker)
    if head == "quiz" and len(parts) == 4 and parts[1] == "vote" and parts[3] in {"long", "short", "skip"}:
        if _SAFE_ID_RE.fullmatch(parts[2]):
            return CallbackAction(kind="quiz", action="vote", arg1=parts[2], arg2=parts[3])
        return None
    if head == "crv" and len(parts) == 2:
        r = _clean_ticker(parts[1])
        if r:
            return CallbackAction(kind="crv", action="show", arg1=r)
    if head == "win" and len(parts) == 3 and parts[1] in {"hr", "wd", "tp", "tt", "st"} and parts[2] in {"7", "14", "30"}:
        return CallbackAction(kind="win", action=parts[1], arg1=parts[2])
    if head == "news":
        if len(parts) == 2 and parts[1] == "all":
            return CallbackAction(kind="news", action="all")
        if len(parts) == 3 and parts[1] == "t":
            t = _clean_ticker(parts[2])
            if t:
                return CallbackAction(kind="news", action="ticker", arg1=t)
    if head == "sec" and len(parts) == 2 and parts[1] in {"fin", "oil", "met", "it", "ind", "fut"}:
        return CallbackAction(kind="sec", action=parts[1])
    if head == "cmp" and len(parts) == 5 and parts[1] == "tf" and parts[2] in {"4h", "1d", "3d"}:
        ta, tb = _clean_ticker(parts[3]), _clean_ticker(parts[4])
        if ta and tb:
            return CallbackAction(kind="cmp", action="tf", arg1=parts[2], arg2=f"{ta}:{tb}")
    if head == "spd" and len(parts) == 5 and parts[1] == "tf" and parts[2] in {"1d", "3d"}:
        ta, tb = _clean_ticker(parts[3]), _clean_ticker(parts[4])
        if ta and tb:
            return CallbackAction(kind="spd", action="tf", arg1=parts[2], arg2=f"{ta}:{tb}")
    if head == "alert" and len(parts) == 3 and parts[1] in {"del", "repeat"}:
        if _SAFE_ID_RE.fullmatch(parts[2]):
            return CallbackAction(kind="alert", action=parts[1], arg1=parts[2])
        return None
    if head == "note" and len(parts) == 3 and parts[1] == "del":
        if _SAFE_ID_RE.fullmatch(parts[2]):
            return CallbackAction(kind="note", action="del", arg1=parts[2])
        return None
    if head == "plan":
        if len(parts) == 2 and parts[1] == "profile":
            return CallbackAction(kind="plan", action="profile")
        if len(parts) == 3 and parts[1] == "t":
            t = _clean_ticker(parts[2])
            if t:
                return CallbackAction(kind="plan", action="ticker", arg1=t)
    return None


def _btn(text: str, callback_data: str) -> dict[str, str]:
    return {"text": text, "callback_data": _clip_cb(callback_data)}


def build_main_menu_keyboard() -> dict[str, object]:
    """Page 1 of interactive /menu hub: Market, contour, and signals (no duplicates/games)."""
    return {
        "inline_keyboard": [
            [
                _btn("🧭 Рынок", "nav:market"),
                _btn("🫀 Пульс", "nav:pulse"),
                _btn("🗺 Карта", "nav:heatmap"),
            ],
            [
                _btn("🔥 Лидеры", "nav:movers"),
                _btn("🧭 Ширина", "nav:breadth"),
                _btn("📐 Уровни", "nav:levels"),
            ],
            [
                _btn("📡 Сигналы", "nav:signals"),
                _btn("📘 Каталог", "nav:catalog"),
                _btn("📈 Стата", "nav:stats"),
            ],
            [
                _btn("🕒 Сессия", "nav:session"),
                _btn("📰 Новости", "nav:news"),
                _btn("📅 Календарь", "nav:calendar"),
            ],
            [
                _btn("➡️ Портфель, контур РФ и сервис", "nav:menu2"),
            ],
        ]
    }


def build_secondary_menu_keyboard() -> dict[str, object]:
    """Page 2 of interactive /menu hub: T-Invest portfolio, RU contour, and analytics."""
    return {
        "inline_keyboard": [
            [
                _btn("💼 Портфель", "nav:portfolio"),
                _btn("🔗 Т-Инвест", "nav:connect"),
                _btn("★ Избр.", "nav:watch"),
            ],
            [
                _btn("🔔 Алерты", "nav:alert"),
                _btn("📒 Дневник", "nav:journal"),
                _btn("📝 Заметки", "nav:note"),
            ],
            [
                _btn("🥇 Металлы", "nav:metals"),
                _btn("💵 Рубль", "nav:rub"),
                _btn("⚖️ Базис", "nav:basis"),
            ],
            [
                _btn("📐 Спреды", "nav:spread"),
                _btn("📈 Кривые", "nav:curve"),
                _btn("🔀 Расхожд.", "nav:divergence"),
            ],
            [
                _btn("🧪 Shadow", "nav:shadow"),
                _btn("❤️ Статус", "nav:health"),
                _btn("⬅️ Рынок", "nav:menu"),
            ],
        ]
    }


def build_compass_nav_keyboard(active: str = "market") -> dict[str, object]:
    """Compact navigation bar attached below text compass screens for 1-tap switching."""
    def _lbl(key: str, label: str) -> str:
        return f"• {label}" if key == active else label

    return {
        "inline_keyboard": [
            [
                _btn(_lbl("market", "🧭 Рынок"), "nav:market"),
                _btn(_lbl("metals", "🥇 Металлы"), "nav:metals"),
                _btn(_lbl("rub", "💵 Рубль"), "nav:rub"),
            ],
            [
                _btn(_lbl("levels", "📐 Уровни"), "nav:levels"),
                _btn(_lbl("calendar", "📅 Календарь"), "nav:calendar"),
                _btn("☰ Меню", "nav:menu"),
            ],
        ]
    }


_NON_TRADABLE_TICKERS = frozenset({"SESSIONS", "SESSION", "MARKET", "ALL", "DAILY", "REPORT"})


def build_signal_action_keyboard(
    ticker: str,
    direction: str = "",
    *,
    exclude_actions: frozenset[str] = frozenset(),
    include_debrief: bool = False,
    include_feedback: bool = False,
) -> dict[str, object] | None:
    """Compact action buttons for a live trading signal or per-ticker tool (no Paper, no duplicates)."""
    del direction
    t = _clean_ticker(ticker)
    if not t or t in _NON_TRADABLE_TICKERS:
        return None
    row1 = [
        b
        for key, b in (
            ("chart", _btn("📊 График", f"sig:chart:{t}")),
            ("ask", _btn("🔍 Разбор", f"sig:ask:{t}")),
            ("watch", _btn("★ Избр.", f"sig:watch:{t}")),
        )
        if key not in exclude_actions
    ]
    row2_items = [
        ("pivot", _btn("📐 Пивот", f"sig:pivot:{t}")),
        ("atr", _btn("🛡 ATR-стоп", f"sig:atr:{t}")),
    ]
    if include_debrief:
        row2_items.append(("debrief", _btn("📍 Статус", f"sig:debrief:{t}")))
    row2 = [b for key, b in row2_items if key not in exclude_actions]
    rows = [r for r in (row1, row2) if r]
    if include_feedback:
        rows.append(
            [_btn(label, f"sig:fb:{code}:{t}") for code, label in SIGNAL_FEEDBACK_ACTIONS]
        )
    if not rows:
        return None
    return {"inline_keyboard": rows}


def build_quiz_vote_keyboard(quiz_id: str) -> dict[str, object]:
    """Inline voting buttons for the weekend 'Угадай импульс' quiz."""
    qid = re.sub(r"[^A-Za-z0-9_-]", "", (quiz_id or ""))[:24]
    return {
        "inline_keyboard": [
            [
                _btn("🟢 Лонг", f"quiz:vote:{qid}:long"),
                _btn("🔴 Шорт", f"quiz:vote:{qid}:short"),
                _btn("⚪ Пропуск", f"quiz:vote:{qid}:skip"),
            ]
        ]
    }


def build_curve_roots_keyboard(
    roots,
    *,
    active_root: str = "",
) -> dict[str, object] | None:
    """Compact 2-row inline switcher for MOEX FORTS term-structure roots (/curve)."""
    priority = ("CR", "SI", "MX", "GL", "GD", "BM", "NG", "EU")
    clean_set = {_clean_ticker(str(r)) for r in (roots or ()) if _clean_ticker(str(r))}
    if not clean_set:
        return None
    ordered = [r for r in priority if r in clean_set]
    ordered.extend(sorted(clean_set - set(ordered)))
    selected = ordered[:8]
    active = _clean_ticker(active_root)
    rows = [
        [
            _btn(f"• {r}" if r == active else r, f"crv:{r}")
            for r in selected[i : i + 4]
        ]
        for i in range(0, len(selected), 4)
    ]
    return {"inline_keyboard": rows}


def build_chart_action_keyboard(
    ticker: str,
    *,
    active_tf: str = "1d",
    mode: str = "moex",
    supports_global: bool = False,
) -> dict[str, object] | None:
    t = _clean_ticker(ticker)
    if not t:
        return None
    tf_norm = active_tf if active_tf in {"1d", "3d", "7d"} else "1d"
    mode_norm = "global" if (supports_global and mode == "global") else "moex"
    tf_prefix = "sig:gtf" if mode_norm == "global" else "sig:tf"
    labels = (("1d", "Сегодня"), ("3d", "3 дня"), ("7d", "7 дней"))
    rows: list[list[dict[str, str]]] = [
        [
            _btn(f"• {lbl}" if code == tf_norm else lbl, f"{tf_prefix}:{code}:{t}")
            for code, lbl in labels
        ]
    ]
    if supports_global:
        rows.append(
            [
                _btn("• 🇷🇺 MOEX" if mode_norm == "moex" else "🇷🇺 MOEX", f"sig:tf:{tf_norm}:{t}"),
                _btn("• 🌍 Глобал → MOEX" if mode_norm == "global" else "🌍 Глобал → MOEX", f"sig:gtf:{tf_norm}:{t}"),
            ]
        )
    rows.append(
        [
            _btn("🔄 Обновить", f"{tf_prefix}:{tf_norm}:{t}"),
            _btn("★ Избр.", f"sig:watch:{t}"),
            _btn("🔍 Разбор", f"sig:ask:{t}"),
        ]
    )
    return {"inline_keyboard": rows}


def build_heatmap_sector_keyboard() -> dict[str, object]:
    """One-row drill-down buttons under /heatmap."""
    return {
        "inline_keyboard": [
            [
                _btn("Финансы", "sec:fin"),
                _btn("Нефтегаз", "sec:oil"),
                _btn("Металлы", "sec:met"),
            ],
            [
                _btn("IT и ритейл", "sec:it"),
                _btn("Пром./Энерг.", "sec:ind"),
                _btn("Фьючерсы", "sec:fut"),
            ],
        ]
    }


def build_compare_action_keyboard(
    ticker_a: str,
    ticker_b: str,
    *,
    active_tf: str = "1d",
) -> dict[str, object] | None:
    ta, tb = _clean_ticker(ticker_a), _clean_ticker(ticker_b)
    if not ta or not tb:
        return None
    tf_norm = active_tf if active_tf in {"4h", "1d", "3d"} else "1d"
    labels = (("4h", "4ч"), ("1d", "1д"), ("3d", "3д"))
    return {
        "inline_keyboard": [
            [
                _btn(f"• {lbl}" if code == tf_norm else lbl, f"cmp:tf:{code}:{ta}:{tb}")
                for code, lbl in labels
            ],
            [
                _btn("🔄 Обновить", f"cmp:tf:{tf_norm}:{ta}:{tb}"),
            ],
        ]
    }


def build_alert_list_keyboard(alerts) -> dict[str, object] | None:
    """Compact 2-column inline delete buttons for up to 6 active price alerts."""
    items = list(alerts)[:6]
    if not items:
        return None
    buttons = []
    for a in items:
        aid = str(getattr(a, "alert_id", "") or "").strip()
        ticker = _clean_ticker(str(getattr(a, "ticker", "") or ""))
        cond = str(getattr(a, "condition", "") or "").lower()
        tp = getattr(a, "target_price", None)
        if not aid or not ticker:
            continue
        if cond == "gt" and tp is not None:
            cond_lbl = f"≥{tp:g}"
        elif cond == "lt" and tp is not None:
            cond_lbl = f"≤{tp:g}"
        else:
            cond_lbl = cond.upper()
        buttons.append(_btn(f"❌ {ticker} {cond_lbl}", f"alert:del:{aid}"))
    if not buttons:
        return None
    rows = [buttons[i : i + 2] for i in range(0, len(buttons), 2)]
    return {"inline_keyboard": rows}


def build_stats_window_keyboard(
    kind: str,
    *,
    active_days: int = 14,
) -> dict[str, object] | None:
    """Single-row 7 / 14 / 30 day switcher attached below stats PNG cards."""
    if kind not in {"hr", "wd", "tp", "tt", "st"}:
        return None
    return {
        "inline_keyboard": [
            [
                _btn(f"• {d} дн." if d == active_days else f"{d} дн.", f"win:{kind}:{d}")
                for d in (7, 14, 30)
            ]
        ]
    }


def build_signals_quick_keyboard(tickers) -> dict[str, object] | None:
    """One-row quick chart buttons for up to 3 unique tickers from /signals."""
    seen: list[str] = []
    for raw in tickers:
        t = _clean_ticker(str(raw or ""))
        if t and t not in seen:
            seen.append(t)
        if len(seen) >= 3:
            break
    if not seen:
        return None
    return {"inline_keyboard": [[_btn(f"📊 {t}", f"sig:chart:{t}") for t in seen]]}


def build_spread_action_keyboard(
    ticker_a: str,
    ticker_b: str,
    *,
    active_tf: str = "3d",
) -> dict[str, object] | None:
    ta, tb = _clean_ticker(ticker_a), _clean_ticker(ticker_b)
    if not ta or not tb:
        return None
    tf_norm = active_tf if active_tf in {"1d", "3d"} else "3d"
    labels = (("1d", "1д"), ("3d", "3д"))
    return {
        "inline_keyboard": [
            [
                _btn(f"• {lbl}" if code == tf_norm else lbl, f"spd:tf:{code}:{ta}:{tb}")
                for code, lbl in labels
            ]
            + [_btn("🔄 Обновить", f"spd:tf:{tf_norm}:{ta}:{tb}")],
        ]
    }


def build_notes_list_keyboard(notes) -> dict[str, object] | None:
    """Compact 2-column inline delete buttons for up to 6 personal notes."""
    items = list(notes)[:6]
    if not items:
        return None
    buttons = []
    for n in items:
        nid = str(getattr(n, "note_id", "") or "").strip()
        if nid:
            buttons.append(_btn(f"❌ {nid}", f"note:del:{nid}"))
    if not buttons:
        return None
    return {"inline_keyboard": [buttons[i : i + 2] for i in range(0, len(buttons), 2)]}


def build_visual_cross_nav_keyboard(
    buttons,
) -> dict[str, object] | None:
    """Single crisp row of up to 4 cross-navigation buttons below visual PNG cards."""
    items = [(str(lbl), str(cb)) for lbl, cb in (buttons or ()) if lbl and cb][:4]
    if not items:
        return None
    return {"inline_keyboard": [[_btn(lbl, cb) for lbl, cb in items]]}


def build_pairs_spread_keyboard(
    pairs,
) -> dict[str, object] | None:
    """1-tap /spread 3d Z-Score chart jump buttons for top 3 dual-class pairs."""
    cleaned: list[tuple[str, str]] = []
    for a, b in pairs or ():
        ca, cb = _clean_ticker(str(a)), _clean_ticker(str(b))
        if ca and cb:
            cleaned.append((ca, cb))
        if len(cleaned) >= 3:
            break
    if not cleaned:
        return None
    return {
        "inline_keyboard": [
            [_btn(f"📐 {a}/{b}", f"spd:tf:3d:{a}:{b}") for a, b in cleaned]
        ]
    }


def build_morning_plan_keyboard(
    tickers=None,
) -> dict[str, object]:
    """Compact 2x2 quick-query keyboard + 1-tap trader profile setup button for 'План дня'."""
    raw_pool = tuple(tickers) if tickers else ("GDH7", "CRH7", "MXH7", "SiH7")
    picked: list[tuple[str, str]] = []
    seen: set[str] = set()
    for raw in raw_pool:
        label = str(raw or "").strip().split("_", 1)[0]
        code = _clean_ticker(label)
        if not code or code in _NON_TRADABLE_TICKERS or code in seen:
            continue
        seen.add(code)
        picked.append((label, code))
        if len(picked) >= 4:
            break
    if not picked:
        picked = [(t, _clean_ticker(t)) for t in ("GDH7", "CRH7", "MXH7", "SiH7")]
    ticker_btns = [_btn(f"📊 {label}", f"plan:t:{code}") for label, code in picked]
    rows = [ticker_btns[i : i + 2] for i in range(0, len(ticker_btns), 2)]
    rows.append([_btn("⚙️ Настроить профиль", "plan:profile")])
    return {"inline_keyboard": rows}


def build_gaps_action_keyboard(
    tickers: Sequence[str],
) -> dict[str, object] | None:
    """Quick-chart buttons (up to 4 unique top tickers) below the /gaps Variant B card."""
    picked: list[tuple[str, str]] = []
    seen: set[str] = set()
    for raw in tickers or ():
        label = str(raw or "").strip().split("_", 1)[0]
        code = _clean_ticker(label)
        if not code or code in _NON_TRADABLE_TICKERS or code in seen:
            continue
        seen.add(code)
        picked.append((label, code))
        if len(picked) >= 4:
            break
    if not picked:
        return None
    btns = [_btn(f"📊 {label}", f"sig:chart:{code}") for label, code in picked]
    if len(btns) <= 2:
        return {"inline_keyboard": [btns]}
    return {"inline_keyboard": [btns[i : i + 2] for i in range(0, len(btns), 2)]}


def build_news_tickers_keyboard(
    clusters,
    *,
    active_ticker: str = "",
) -> dict[str, object] | None:
    """1-tap ticker filter buttons below /news (up to 4 unique tickers)."""
    active = _clean_ticker(active_ticker)
    seen: list[str] = []
    for cl in clusters or ():
        for raw in (getattr(cl, "tickers", ()) or ()):
            t = _clean_ticker(str(raw or ""))
            if t and t not in seen:
                seen.append(t)
            if len(seen) >= 4:
                break
        if len(seen) >= 4:
            break
    if not seen and not active:
        return None
    rows: list[list[dict[str, str]]] = []
    if seen:
        rows.append([
            _btn(f"• {t}" if t == active else f"📰 {t}", f"news:t:{t}")
            for t in seen
        ])
    if active:
        rows.append([_btn("📰 Все новости", "news:all")])
    return {"inline_keyboard": rows} if rows else None
