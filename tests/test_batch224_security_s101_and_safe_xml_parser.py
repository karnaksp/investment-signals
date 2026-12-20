"""Batch 224 security hardening checks: zero S101 asserts and XXE-safe XML parsing."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from tinvest_signal_engine.adapters.xml_safety import parse_safe_xml_root

_REPO_ROOT = Path(__file__).resolve().parents[1]
_SRC_ROOT = _REPO_ROOT / "src" / "tinvest_signal_engine"
_RSS_ADAPTERS = (
    _SRC_ROOT / "adapters" / "internet_news_search.py",
    _SRC_ROOT / "adapters" / "news_hub.py",
    _SRC_ROOT / "adapters" / "news_provider.py",
)


def test_parse_safe_xml_root_accepts_rss_and_blocks_xxe_and_oversized() -> None:
    valid = b"<rss><channel><item><title>OK</title></item></channel></rss>"
    root = parse_safe_xml_root(valid)
    assert root.findtext(".//title") == "OK"

    root_str = parse_safe_xml_root(valid.decode("utf-8"))
    assert root_str.findtext(".//title") == "OK"

    doctype_payload = b'<?xml version="1.0"?><!DOCTYPE foo [<!ELEMENT foo ANY>]><rss/>'
    with pytest.raises(ValueError, match="Forbidden XML construct"):
        parse_safe_xml_root(doctype_payload)

    entity_payload = b'<?xml version="1.0"?><!entity xxe SYSTEM "file:///etc/passwd"><rss/>'
    with pytest.raises(ValueError, match="Forbidden XML construct"):
        parse_safe_xml_root(entity_payload)

    oversized = b"<rss>" + b"a" * 128 + b"</rss>"
    with pytest.raises(ValueError, match="exceeds limit"):
        parse_safe_xml_root(oversized, max_bytes=64)


def test_rss_adapters_route_through_parse_safe_xml_root() -> None:
    for path in _RSS_ADAPTERS:
        text = path.read_text(encoding="utf-8")
        assert "parse_safe_xml_root(" in text, f"{path.name} missing parse_safe_xml_root"
        assert "ET.fromstring(" not in text, f"{path.name} still calls raw ET.fromstring"


def test_src_has_zero_s101_and_s314_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=S101,S314",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"ruff S101/S314 findings:\n{result.stdout}\n{result.stderr}"
