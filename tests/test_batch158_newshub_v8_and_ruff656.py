"""Batch 158 regression tests: NewsHub sentiment precision v8 & 656/644 ruff lock."""

from __future__ import annotations

from pathlib import Path
import shutil
import subprocess

import pytest

from tinvest_signal_engine.domain.news_intelligence import classify_news_item

_NEW_6_SRC_RULES = "PLR5501,PLC0207,PYI034,ARG004,ARG005,N802"
_NEW_4_TESTS_RULES = "PLR5501,PLC0207,PYI034,ARG004"


def test_newshub_v8_dividends_sanation_and_tanker_attack_sentiment() -> None:
    fixr = classify_news_item(title='"Фикс Прайс" выплатит дивиденды в размере 0,1 рубля на акцию')
    assert fixr.sentiment == "POSITIVE"

    smlt = classify_news_item(
        title="ЦБ считает важным учесть интересы владельцев облигаций при добанкротной санации «Самолета»"
    )
    assert smlt.sentiment == "NEGATIVE"

    tanker = classify_news_item(title="КСИР сообщил о подрыве двух танкеров в районе Ормузского пролива")
    assert tanker.sentiment == "NEGATIVE"

    cancel = classify_news_item(title="Совет директоров рекомендовал отказаться от выплаты дивидендов")
    assert cancel.sentiment != "POSITIVE"


def test_ruff_656_src_and_644_tests_guard() -> None:
    src_rules = _NEW_6_SRC_RULES.split(",")
    tests_rules = _NEW_4_TESTS_RULES.split(",")
    assert len(src_rules) == 6
    assert len(set(src_rules)) == 6
    assert len(tests_rules) == 4
    assert len(set(tests_rules)) == 4

    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]

    for target in ("src/tinvest_signal_engine", "scripts"):
        res = subprocess.run(
            [
                ruff_bin,
                "check",
                f"--select={_NEW_6_SRC_RULES}",
                "--exclude=src/tinvest_signal_engine/proto_gen/*",
                target,
            ],
            cwd=root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"ruff failed on {target}:\n{res.stdout}\n{res.stderr}"

    res_t = subprocess.run(
        [ruff_bin, "check", f"--select={_NEW_4_TESTS_RULES}", "tests"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_t.returncode == 0, f"ruff failed on tests:\n{res_t.stdout}\n{res_t.stderr}"
