"""Context-local Telegram user scope helper for per-user personal stores."""

from __future__ import annotations

import contextlib
import contextvars
import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

_ACTIVE_USER_ID: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "active_telegram_user_id",
    default=None,
)
_VALID_UID_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")


def normalize_user_id(user_id: int | str | None) -> str | None:
    """Normalize a Telegram user ID into a safe Redis/filename segment, or None for default."""
    if user_id is None or isinstance(user_id, bool):
        return None
    raw = str(user_id).strip()
    if not raw or raw.lower() == "default":
        return None
    if not _VALID_UID_RE.fullmatch(raw):
        return None
    return raw


def get_active_user_id() -> str | None:
    """Return the active context-local Telegram user ID, if any."""
    return _ACTIVE_USER_ID.get()


def set_active_user_id(user_id: int | str | None) -> None:
    """Set or clear the active context-local Telegram user ID for this update."""
    _ACTIVE_USER_ID.set(normalize_user_id(user_id))


@contextlib.contextmanager
def active_user_scope(user_id: int | str | None) -> Iterator[None]:
    """Temporarily bind a Telegram user ID for nested store operations."""
    token = _ACTIVE_USER_ID.set(normalize_user_id(user_id))
    try:
        yield
    finally:
        _ACTIVE_USER_ID.reset(token)


def resolve_effective_user_id(explicit_user_id: int | str | None = None) -> str | None:
    """Return normalized explicit user_id when provided, else the active context user_id."""
    if explicit_user_id is not None:
        return normalize_user_id(explicit_user_id)
    return _ACTIVE_USER_ID.get()


def scoped_mirror_path(base_path: Path, uid: str | None) -> Path:
    """Derive a per-user JSON mirror path while leaving legacy path untouched for default."""
    if not uid:
        return base_path
    return base_path.with_name(f"{base_path.stem}-u-{uid}{base_path.suffix}")
