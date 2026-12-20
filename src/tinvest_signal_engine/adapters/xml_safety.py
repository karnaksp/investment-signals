"""Hardened XML parsing helpers for untrusted external RSS/Atom feeds."""

from __future__ import annotations

import xml.etree.ElementTree as ET

DEFAULT_MAX_XML_BYTES = 2_000_000
_FORBIDDEN_XML_TOKENS = (b"<!doctype", b"<!entity")


def parse_safe_xml_root(
    raw: str | bytes,
    *,
    max_bytes: int = DEFAULT_MAX_XML_BYTES,
) -> ET.Element:
    """Parse external XML while rejecting oversized payloads, DOCTYPE, and ENTITY declarations."""
    payload = raw.encode("utf-8") if isinstance(raw, str) else raw
    if len(payload) > max_bytes:
        raise ValueError(f"XML payload exceeds limit ({len(payload)} > {max_bytes} bytes)")
    lowered = payload.lower()
    for token in _FORBIDDEN_XML_TOKENS:
        if token in lowered:
            raise ValueError(f"Forbidden XML construct detected: {token.decode('ascii')}")
    return ET.fromstring(payload)  # noqa: S314
