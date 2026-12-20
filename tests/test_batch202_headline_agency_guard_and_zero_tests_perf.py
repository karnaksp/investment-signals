"""Batch 202 (Stages 817-820): short-headline agency guard and zero PERF warnings in src/ + tests/."""

from __future__ import annotations

import ast
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from tinvest_signal_engine.domain.news_intelligence import clean_news_headline


def test_clean_news_headline_keeps_short_title_when_right_is_agency() -> None:
    """Short real headlines must never collapse into a trailing wire-agency name."""
    assert clean_news_headline("ЦБ сохранил ставку // Интерфакс") == "ЦБ сохранил ставку"
    assert clean_news_headline("Нефть выросла // ПРАЙМ.") == "Нефть выросла"
    assert clean_news_headline("Сбер отчитался // ТАСС") == "Сбер отчитался"
    assert clean_news_headline("Газпром снизил добычу // Reuters") == "Газпром снизил добычу"


def test_clean_news_headline_keeps_rubric_prefix_and_double_headline_contracts() -> None:
    """Preserve Kommersant short rubric prefixes and long double-headline truncation."""
    assert (
        clean_news_headline("Срочно // ЦБ РФ сохранил ключевую ставку")
        == "ЦБ РФ сохранил ключевую ставку"
    )
    assert (
        clean_news_headline("ЦБ РФ сохранил ключевую ставку на уровне 14% // Комментарий регулятора")
        == "ЦБ РФ сохранил ключевую ставку на уровне 14%"
    )


def test_src_and_tests_have_zero_ruff_perf_warnings() -> None:
    """Permanent guard locking both src/ and tests/ to 0 Ruff PERF warnings."""
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    repo_root = Path(__file__).resolve().parent.parent
    proc = subprocess.run(
        [
            ruff_bin,
            "check",
            "--select=PERF",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "tests/",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Ruff PERF warnings found:\n{proc.stdout}\n{proc.stderr}"


def test_domain_news_intelligence_remains_pure_stdlib() -> None:
    """Clean Architecture guard: domain/news_intelligence.py imports only stdlib or domain."""
    repo_root = Path(__file__).resolve().parent.parent
    target = repo_root / "src/tinvest_signal_engine/domain/news_intelligence.py"
    tree = ast.parse(target.read_text(encoding="utf-8"), filename=str(target))
    stdlib = sys.stdlib_module_names
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root_pkg = alias.name.split(".")[0]
                assert root_pkg in stdlib or alias.name.startswith("tinvest_signal_engine.domain"), (
                    f"Disallowed import in domain: {alias.name}"
                )
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            root_pkg = node.module.split(".")[0]
            assert root_pkg in stdlib or node.module.startswith("tinvest_signal_engine.domain"), (
                f"Disallowed import-from in domain: {node.module}"
            )
