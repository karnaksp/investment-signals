"""Batch 225 security hardening checks: zero S310 URL opens in ClickHouse HTTP adapters."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from urllib.request import Request

import pytest

from tinvest_signal_engine.adapters.http_url_safety import (
    build_http_request,
    open_http_url,
    validate_http_url,
)

_REPO_ROOT = Path(__file__).resolve().parents[1]
_SRC_ROOT = _REPO_ROOT / "src" / "tinvest_signal_engine"
_CLICKHOUSE_HTTP_ADAPTERS = (
    _SRC_ROOT / "adapters" / "clickhouse_detector_observations.py",
    _SRC_ROOT / "adapters" / "clickhouse_historical_candle_import.py",
    _SRC_ROOT / "adapters" / "clickhouse_prospective_scientific_observations.py",
    _SRC_ROOT / "adapters" / "clickhouse_reference_ticks.py",
    _SRC_ROOT / "adapters" / "clickhouse_scientific_candles.py",
    _SRC_ROOT / "adapters" / "composite_scientific_candle_cache.py",
    _SRC_ROOT / "adapters" / "morning_retracement_runtime.py",
)


def test_http_url_safety_allows_http_https_and_blocks_other_schemes() -> None:
    http_url = "http://clickhouse:8123/?database=default"
    https_url = "https://example.com/query"
    assert validate_http_url(http_url) == http_url
    assert validate_http_url(https_url) == https_url

    calls: list[tuple[str, float]] = []

    def fake_opener(req: Request, *, timeout: float) -> str:
        calls.append((req.full_url, timeout))
        return "ok"

    req = build_http_request(https_url, data=b"SELECT 1", headers={"X-Test": "1"}, method="POST")
    assert open_http_url(req, timeout=5.0, opener=fake_opener) == "ok"
    assert calls == [(https_url, 5.0)]

    for bad_url in (
        "file:///etc/passwd",
        "ftp://host/file",
        "javascript:alert(1)",
        "http:///no-host",
        "",
    ):
        with pytest.raises(ValueError, match="Unsupported URL scheme or missing host"):
            validate_http_url(bad_url)
        with pytest.raises(ValueError, match="Unsupported URL scheme or missing host"):
            build_http_request(bad_url)
        bad_req = (
            Request(bad_url)  # noqa: S310 - intentional negative test for rejected URL schemes
            if bad_url.startswith(("file:", "ftp:", "http:"))
            else None
        )
        if bad_req is not None:
            with pytest.raises(ValueError, match="Unsupported URL scheme or missing host"):
                open_http_url(bad_req, timeout=1.0, opener=fake_opener)

    assert calls == [(https_url, 5.0)]


def test_clickhouse_http_adapters_route_through_http_url_safety() -> None:
    for path in _CLICKHOUSE_HTTP_ADAPTERS:
        text = path.read_text(encoding="utf-8")
        assert "build_http_request(" in text, f"{path.name} missing build_http_request"
        assert "open_http_url(" in text, f"{path.name} missing open_http_url"
        assert "Request(" not in text, f"{path.name} still calls raw Request("
        assert "urlopen(" not in text, f"{path.name} still calls direct urlopen("


def test_src_has_zero_s101_s310_s314_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=S101,S310,S314",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"ruff S101/S310/S314 findings:\n{result.stdout}\n{result.stderr}"
