"""Batch 237 checks: news headline em-dash spacing and zero TC001 imports in domain/."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

from tinvest_signal_engine.domain.news_intelligence import clean_news_headline

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_clean_news_headline_normalizes_emdash_spacing() -> None:
    assert (
        clean_news_headline("МТС проведёт заседание СД: в повестке— одобрение сделок")
        == "МТС проведёт заседание СД: в повестке — одобрение сделок"
    )
    assert clean_news_headline("A—B") == "A — B"
    assert clean_news_headline("A —B") == "A — B"
    assert clean_news_headline("Новость дня // Интерфакс") == "Новость дня"


def test_domain_has_zero_tc001_findings() -> None:
    result = subprocess.run(
        [shutil.which("ruff") or "/opt/homebrew/bin/ruff", "check", "--select=TC001", "src/tinvest_signal_engine/domain"],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"TC001 findings in domain/:\n{result.stdout}\n{result.stderr}"
