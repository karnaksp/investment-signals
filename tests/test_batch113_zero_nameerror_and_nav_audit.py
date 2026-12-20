"""Batch 113 tests: zero F821/F811/F6xx/F7xx across src/, is_moex_holiday naive dt, /curve UNKNOWN, & nav:* audit."""

from __future__ import annotations

import ast
from datetime import datetime, timezone
from pathlib import Path
import re
import shutil
import subprocess

import pytest

from tinvest_signal_engine.domain.market_regime import is_moex_holiday
from tinvest_signal_engine.domain.telegram_callbacks import parse_callback_data


def test_is_moex_holiday_handles_naive_and_aware_datetimes() -> None:
    # Naive MSK/UTC datetimes previously raised NameError: name 'timezone' is not defined
    assert is_moex_holiday(datetime(2027, 1, 1, 12, 0)) is True  # noqa: DTZ001
    # Naive UTC 2026-12-31 22:00 -> 2027-01-01 01:00 MSK (official holiday)
    assert is_moex_holiday(datetime(2026, 12, 31, 22, 0)) is True  # noqa: DTZ001
    assert is_moex_holiday(datetime(2027, 1, 1, 9, 0, tzinfo=timezone.utc)) is True
    assert is_moex_holiday(datetime(2026, 12, 22, 10, 0)) is False  # noqa: DTZ001


def test_curve_unknown_branch_imports_overview_html_without_nameerror() -> None:
    tcs_path = Path("src/tinvest_signal_engine/services/trader_copilot_service.py")
    src = tcs_path.read_text(encoding="utf-8")
    tree = ast.parse(src, filename=str(tcs_path))

    imported_in_curve = set()
    used_in_curve = False
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.If)
            and isinstance(node.test, ast.Compare)
            and isinstance(node.test.left, ast.Name)
            and node.test.left.id == "zero_token_cmd"
            and any(isinstance(c, ast.Constant) and c.value == "/curve" for c in node.test.comparators)
        ):
            for sub in ast.walk(node):
                if isinstance(sub, ast.ImportFrom):
                    for alias in sub.names:
                        imported_in_curve.add(alias.asname or alias.name)
                if isinstance(sub, ast.Name) and sub.id == "build_futures_curves_overview_html":
                    used_in_curve = True
    assert used_in_curve, "Expected /curve branch to call build_futures_curves_overview_html"
    assert "build_futures_curves_overview_html" in imported_in_curve


def test_all_emitted_nav_callbacks_parse_and_are_handled() -> None:
    emitted_nav: set[str] = set()
    for p in (
        Path("src/tinvest_signal_engine/services/visual_card_service.py"),
        Path("src/tinvest_signal_engine/domain/telegram_callbacks.py"),
        Path("src/tinvest_signal_engine/services/trader_copilot_service.py"),
    ):
        for m in re.finditer(r'["\'](nav:[a-z0-9_:-]+)["\']', p.read_text(encoding="utf-8")):
            emitted_nav.add(m.group(1))

    assert len(emitted_nav) >= 40
    for cb in sorted(emitted_nav):
        parsed = parse_callback_data(cb)
        assert parsed is not None, f"nav callback failed to parse: {cb}"
        assert parsed.kind == "nav"

    tcs_lines = Path("src/tinvest_signal_engine/services/trader_copilot_service.py").read_text(encoding="utf-8").splitlines()
    start = next(i for i, ln in enumerate(tcs_lines) if 'if action.kind == "nav":' in ln)
    end = next(i for i in range(start + 1, len(tcs_lines)) if tcs_lines[i].startswith("    if action.kind =="))
    nav_block = "\n".join(tcs_lines[start:end])

    missing = sorted(
        cb for cb in emitted_nav
        if f'"{cb.split(":", 1)[1]}"' not in nav_block and f"'{cb.split(':', 1)[1]}'" not in nav_block
    )
    assert not missing, f"Unhandled nav:* callbacks: {missing}"


def test_zero_ruff_undefined_or_redefined_names_in_src() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    res = subprocess.run(
        [
            ruff_bin,
            "check",
            "--select",
            "F601,F602,F621,F622,F631,F632,F633,F634,F701,F702,F704,F706,F707,F811,F821,F822,F823",
            "src/tinvest_signal_engine",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"ruff critical check failed:\n{res.stdout}\n{res.stderr}"
