"""Pure-domain word-boundary text truncation utilities."""

from __future__ import annotations

import re

_TRAILING_RU_STOPWORDS = frozenset({
    "в",
    "во",
    "на",
    "при",
    "о",
    "об",
    "по",
    "с",
    "со",
    "из",
    "за",
    "к",
    "ко",
    "от",
    "до",
    "для",
    "у",
    "и",
    "а",
    "но",
    "или",
    "что",
    "как",
    "не",
    "ни",
})

_TRAILING_PUNCT = ",;:-—–.…(/["
_STOPWORD_STRIP_CHARS = "«»\"'().,;:-—–"
_MULTILINE_TRAILING = " \t\n,;:-—–.…"


def truncate_text_ellipsis(text: str, max_len: int, *, ellipsis: str = "...") -> str:
    """Collapse whitespace and truncate text on a word boundary with ellipsis."""
    cleaned = " ".join((text or "").split())
    if max_len <= 0:
        return ""
    if len(cleaned) <= max_len:
        return cleaned
    if max_len <= len(ellipsis):
        return ellipsis[:max_len]

    budget = max_len - len(ellipsis)
    window = cleaned[: budget + 1]
    cut = window.rsplit(" ", 1)[0] if " " in window else cleaned[:budget]

    cut = cut.rstrip(_TRAILING_PUNCT)
    if cut:
        parts = cut.split()
        while (
            len(parts) > 1
            and parts[-1].lower().strip(_STOPWORD_STRIP_CHARS) in _TRAILING_RU_STOPWORDS
        ):
            parts.pop()
        cut = " ".join(parts).rstrip(_TRAILING_PUNCT)

    if not cut:
        cut = cleaned[:budget].rstrip(_TRAILING_PUNCT)
    return f"{cut}{ellipsis}"


def truncate_multiline_ellipsis(text: str, max_len: int, *, ellipsis: str = "...") -> str:
    """Truncate multiline text at a whitespace boundary preserving line breaks."""
    raw = text or ""
    if max_len <= 0:
        return ""
    if len(raw) <= max_len:
        return raw
    if max_len <= len(ellipsis):
        return ellipsis[:max_len]

    budget = max_len - len(ellipsis)
    window = raw[: budget + 1]
    ws = max(window.rfind("\n"), window.rfind(" "))
    cut = window[:ws] if ws > 0 else raw[:budget]
    cut = cut.rstrip(_MULTILINE_TRAILING)
    if not cut:
        cut = raw[:budget].rstrip(".…")
    return f"{cut}{ellipsis}"


_PAIR_PERPA_RE = re.compile(
    r"^(BTC|ETH|SOL|XRP|TRX|TON|DOGE|ADA|AVAX|DOT|LINK|LTC|BNB|USD|EUR|CNY|GLD|SLV)(USD|USDT|RUB)PERPA$",
    re.IGNORECASE,
)
_SINGLE_PERPA_RE = re.compile(r"^([A-Za-z0-9]{2,8})PERPA$", re.IGNORECASE)
_PAIR_PERP_F_RE = re.compile(
    r"^(BTC|ETH|SOL|XRP|TRX|TON|USD|EUR|CNY|GLD|SLV)(USD|RUB)F$",
    re.IGNORECASE,
)
_PAIR_SPREAD_SLASH_RE = re.compile(
    r"(https?://\S+)|(?<![A-Za-z0-9_/])([A-Za-z0-9]{2,12}PERPA)/([A-Za-z0-9]{2,12}(?:USD|RUB)F)(?![A-Za-z0-9_])",
    re.IGNORECASE,
)
_URL_OR_TICKER_RE = re.compile(
    r"(https?://\S+)|(?<![A-Za-z0-9_])([A-Za-z0-9]{2,12}(?:PERPA|(?:USD|RUB)F))(?![A-Za-z0-9_])",
    re.IGNORECASE,
)
_QUOTE_ONLY_ROOTS = frozenset({"USD", "USDT", "RUB"})


def format_display_ticker(ticker: str) -> str:
    """Format neo-asset/crypto/FX perpetual tickers for human-readable display."""
    raw = (ticker or "").strip()
    if not raw:
        return ""
    m_pair_perpa = _PAIR_PERPA_RE.match(raw)
    if m_pair_perpa:
        return f"{m_pair_perpa.group(1).upper()}/{m_pair_perpa.group(2).upper()}Perpa"
    m_single_perpa = _SINGLE_PERPA_RE.match(raw)
    if m_single_perpa and m_single_perpa.group(1).upper() not in _QUOTE_ONLY_ROOTS:
        return f"{m_single_perpa.group(1).upper()}Perpa"
    m_pair_f = _PAIR_PERP_F_RE.match(raw)
    if m_pair_f:
        return f"{m_pair_f.group(1).upper()}/{m_pair_f.group(2).upper()}F"
    return raw


def format_display_tickers_in_text(text: str) -> str:
    """Replace raw perpetual tickers in prose while leaving URLs untouched."""
    if not text:
        return ""

    def _replace_spread(match: re.Match[str]) -> str:
        if match.group(1):
            return match.group(1)
        return f"{format_display_ticker(match.group(2))} ↔ {format_display_ticker(match.group(3))}"

    def _replace_token(match: re.Match[str]) -> str:
        if match.group(1):
            return match.group(1)
        return format_display_ticker(match.group(2))

    out = _PAIR_SPREAD_SLASH_RE.sub(_replace_spread, text)
    return _URL_OR_TICKER_RE.sub(_replace_token, out)
