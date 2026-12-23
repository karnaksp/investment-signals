"""Pure-domain word-boundary text truncation utilities."""

from __future__ import annotations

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
