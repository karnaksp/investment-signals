"""Strict context-aware inline keyboard policy for Telegram bot commands and alerts."""

from __future__ import annotations

from enum import StrEnum


class KeyboardCategory(StrEnum):
    NONE = "none"
    MENU = "menu"
    LIVE_SIGNAL = "live_signal"
    PER_TICKER = "per_ticker"
    ACTIONABLE_LIST = "actionable_list"
    WINDOWED_STATS = "windowed_stats"
    INTERACTIVE_CHART = "interactive_chart"
    CURVE_SWITCHER = "curve_switcher"
    HEATMAP_SECTORS = "heatmap_sectors"
    NEWS_FILTER = "news_filter"
    SIGNALS_QUICK = "signals_quick"


# Commands that MUST NEVER attach inline buttons (calculators, system, account, docs).
ZERO_BUTTON_COMMANDS: frozenset[str] = frozenset(
    {
        "/risk",
        "/riskcalc",
        "/rr",
        "/fee",
        "/avg",
        "/pnl",
        "/div",
        "/margin",
        "/tax",
        "/bond",
        "/cbr",
        "/kelly",
        "/compound",
        "/health",
        "/shadow",
        "/catalog",
        "/glossary",
        "/connect",
        "/disconnect",
        "/help",
        "/portfolio",
        "/pos",
        "/watch",
        "/journal",
        "/week",
        "/stress",
        "/recap",
        "/digest",
        "/market",
        "/metals",
        "/rub",
        "/levels",
        "/calendar",
        "/movers",
        "/vol",
        "/breadth",
        "/sectors",
        "/corr",
        "/basis",
        "/divergence",
        "/exp",
        "/session",
        "/pulse",
        "/ask",
    }
)

# Per-ticker commands whose own button must never be repeated beneath their output.
PER_TICKER_SELF_BUTTON_EXCLUSIONS: dict[str, frozenset[str]] = {
    "/pivot": frozenset({"pivot"}),
    "/atr": frozenset({"atr"}),
    "/chart": frozenset({"chart"}),
    "/snap": frozenset(),
    "/check": frozenset(),
}

WINDOWED_STATS_COMMANDS: dict[str, str] = {
    "/stats": "st",
    "/hours": "hr",
    "/weekdays": "wd",
    "/toptickers": "tt",
}


def get_command_keyboard_category(command: str) -> KeyboardCategory:
    """Classify a canonical slash command into its allowed inline keyboard policy."""
    cmd = (command or "").strip().lower()
    if not cmd.startswith("/"):
        cmd = f"/{cmd}"
    if cmd == "/menu":
        return KeyboardCategory.MENU
    if cmd in {"/alert", "/note"}:
        return KeyboardCategory.ACTIONABLE_LIST
    if cmd in WINDOWED_STATS_COMMANDS:
        return KeyboardCategory.WINDOWED_STATS
    if cmd in {"/chart", "/compare", "/spread"}:
        return KeyboardCategory.INTERACTIVE_CHART
    if cmd == "/curve":
        return KeyboardCategory.CURVE_SWITCHER
    if cmd == "/heatmap":
        return KeyboardCategory.HEATMAP_SECTORS
    if cmd == "/news":
        return KeyboardCategory.NEWS_FILTER
    if cmd == "/signals":
        return KeyboardCategory.SIGNALS_QUICK
    if cmd in PER_TICKER_SELF_BUTTON_EXCLUSIONS:
        return KeyboardCategory.PER_TICKER
    return KeyboardCategory.NONE


def should_attach_keyboard(command: str, *, is_alert_topic: bool = False) -> bool:
    """Return False for alerts topic and zero-button categories."""
    if is_alert_topic:
        return False
    return get_command_keyboard_category(command) != KeyboardCategory.NONE


def excluded_ticker_actions_for_command(command: str) -> frozenset[str]:
    """Return action keys that must be hidden under a per-ticker command."""
    cmd = (command or "").strip().lower()
    if not cmd.startswith("/"):
        cmd = f"/{cmd}"
    return PER_TICKER_SELF_BUTTON_EXCLUSIONS.get(cmd, frozenset())
