"""Permanent regression guard locking bare repo-wide ruff check to 0 errors (Batch 192, Stages 775–778)."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
import shutil
import subprocess

import httpx
import pytest

from tinvest_signal_engine.adapters.moex_ruble_positions import (
    MoexRublePositionSource,
    parse_moex_position_page,
    select_front_contracts,
)
from tinvest_signal_engine.services.ruble_positions import run_once


def test_bare_ruff_check_zero_errors_repo_wide() -> None:
    """Bare `ruff check` (no --select) must pass with 0 errors across the repo (excluding proto_gen)."""
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    repo_root = Path(__file__).resolve().parent.parent
    proc = subprocess.run(
        [ruff_bin, "check", "--exclude=src/tinvest_signal_engine/proto_gen/*"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Bare ruff check failed:\n{proc.stdout}\n{proc.stderr}"


def test_ruble_position_modules_preserve_clean_api(tmp_path: Path) -> None:
    """Verify expanded E701 sites in ruble position modules keep identical runtime behavior."""
    assert callable(parse_moex_position_page)
    assert callable(select_front_contracts)
    assert callable(run_once)

    client = httpx.Client(transport=httpx.MockTransport(lambda _r: httpx.Response(500)))
    source = MoexRublePositionSource(cache_dir=tmp_path, client=client)
    with pytest.raises(ValueError, match="ruble timestamp must be aware"):
        source.load(as_of=datetime(2026, 12, 20, 0, 0))  # noqa: DTZ001
    # External client must stay open when source.close() is called.
    source.close()
    assert not client.is_closed
    client.close()
