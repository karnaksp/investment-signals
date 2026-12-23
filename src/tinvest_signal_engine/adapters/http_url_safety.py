"""HTTP/HTTPS scheme enforcement helpers for outbound adapter requests."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

_ALLOWED_HTTP_SCHEMES = frozenset({"http", "https"})


def validate_http_url(url: str) -> str:
    """Allow only explicit ``http`` or ``https`` URLs with a non-empty hostname."""
    if not url:
        raise ValueError(f"Unsupported URL scheme or missing host for HTTP adapter: {url!r}")
    if any(ord(ch) < 32 or ch.isspace() for ch in url):
        raise ValueError(f"Invalid control/whitespace characters in HTTP URL: {url!r}")
    parsed = urlsplit(url)
    if parsed.scheme.lower() not in _ALLOWED_HTTP_SCHEMES or not parsed.hostname:
        raise ValueError(f"Unsupported URL scheme or missing host for HTTP adapter: {url!r}")
    return url


def build_http_request(
    url: str,
    *,
    data: bytes | None = None,
    headers: Mapping[str, str] | None = None,
    method: str | None = None,
) -> Request:
    """Build a ``urllib.request.Request`` after validating its scheme and host."""
    validate_http_url(url)
    return Request(  # noqa: S310
        url,
        data=data,
        headers=dict(headers) if headers is not None else {},
        method=method,
    )


def open_http_url(
    request: Request,
    *,
    timeout: float,
    opener: Callable[..., Any] | None = None,
) -> Any:
    """Open an already-built HTTP/HTTPS request, allowing injectable openers for tests."""
    validate_http_url(request.full_url)
    if opener is not None:
        return opener(request, timeout=timeout)
    return urlopen(request, timeout=timeout)  # noqa: S310
