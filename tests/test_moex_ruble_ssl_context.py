"""Regression test: MoexRublePositionSource uses system SSL trust store (Russian Trusted Root CA)."""

from __future__ import annotations

import ssl
from typing import TYPE_CHECKING, Any

import httpx

from tinvest_signal_engine.adapters.moex_ruble_positions import MoexRublePositionSource

if TYPE_CHECKING:
    from pathlib import Path


def test_moex_ruble_position_source_uses_system_ssl_context(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    captured: dict[str, Any] = {}

    class _FakeClient:
        def __init__(self, **kwargs: Any) -> None:
            captured.update(kwargs)

        def close(self) -> None:
            return None

    monkeypatch.setattr(httpx, "Client", _FakeClient)
    source = MoexRublePositionSource(cache_dir=tmp_path)
    try:
        assert isinstance(captured.get("verify"), ssl.SSLContext)
        assert captured["verify"].verify_mode == ssl.CERT_REQUIRED
    finally:
        source.close()
