"""Batch 232 checks: zero SLF001 private-member accesses across all of src/."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

from tinvest_signal_engine.config import DetectorSettings
from tinvest_signal_engine.detector_core import SignalDetector
from tinvest_signal_engine.sinks import TelegramAlertSink, WebhookAlertSink

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_src_has_zero_slf001_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=SLF",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"ruff SLF findings:\n{result.stdout}\n{result.stderr}"


def test_public_encapsulation_properties_expose_underlying_state() -> None:
    webhook = WebhookAlertSink("https://example.com/hook")
    telegram = TelegramAlertSink(bot_token="tok", chat_id="1", message_thread_id=7)
    try:
        assert webhook.webhook_url == "https://example.com/hook"
        assert telegram.bot_token == "tok"
        assert telegram.chat_id == "1"
        assert telegram.message_thread_id == 7
        assert telegram.client is not None
    finally:
        webhook.close()
        telegram.close()

    detector = SignalDetector(DetectorSettings())
    assert detector.instrument_states == {}
    assert detector.mid_track == {}
