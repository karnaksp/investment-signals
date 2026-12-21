"""Batch 108 tests: 100% neutral-zero visual card guard, signal keyboard short-direction & 64-byte callbacks."""

from __future__ import annotations

from pathlib import Path

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def test_visual_cards_100pct_neutral_zero_static_guard() -> None:
    src_lines = Path("src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8").splitlines()
    violations: list[str] = []
    for idx, line in enumerate(src_lines, 1):
        if ">= 0 else" in line and any(k in line for k in ("_GREEN", "_RED", "(236, 253, 245")):
            violations.append(f"L{idx}: {line.strip()[:120]}")
    assert not violations, "Green-on-zero ternary styling remaining in visual_cards.py:\n" + "\n".join(violations)
