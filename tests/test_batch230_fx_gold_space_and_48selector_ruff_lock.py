"""Batch 230 checks: /fx COMEX Gold space formatting and 48-selector master Ruff lock."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

from tinvest_signal_engine import metrics
from tinvest_signal_engine.adapters import signal_llm_factory
from tinvest_signal_engine.adapters.visual_cards import render_fx_contour_png
from tinvest_signal_engine.domain.fx_contour import FxContourSnapshot

_REPO_ROOT = Path(__file__).resolve().parents[1]
_MASTER_48_SELECT = (
    "W,F,E4,E7,E9,TID,Q,FIX,TD,N,EXE,PERF,C4,FURB,B,SIM,PIE,RET,RSE,"
    "T10,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,G,FA,A,PYI,INT,NPY,PD,AIR,"
    "DJ,ERA,PGH,TRY300,TRY400,TRY401,PT,RUF,UP,PLE,PLW,PTH"
)
_MASTER_IGNORE = "N818,PT018,RUF001,RUF002,RUF003,RUF100"


def test_visual_cards_has_zero_comma_thousands_separators() -> None:
    vc_path = _REPO_ROOT / "src" / "tinvest_signal_engine" / "adapters" / "visual_cards.py"
    offending = [
        f"{idx}: {line}"
        for idx, line in enumerate(vc_path.read_text(encoding="utf-8").splitlines(), start=1)
        if ":,." in line and '.replace(",", " ")' not in line
    ]
    assert not offending, "Comma thousands separators found:\n" + "\n".join(offending)

    snap = FxContourSnapshot(
        si_contract="SIH7",
        si_usdrub=85.03,
        cr_contract="CRH7",
        cr_cnyrub=12.6565,
        eu_contract="EUH7",
        eu_eurrub=91.19,
        global_usdcny=6.7034,
        cross_usdrub_via_cny=84.84,
        spread_si_vs_cny_pct=0.23,
        gl_contract="GLH7",
        gl_rub_per_gram=10200.0,
        global_gold_usd_oz=3677.9,
        gold_implied_usdrub=86.40,
        spread_gold_vs_si_pct=1.61,
        verdict_ru="Премия GL +1.61% — спрос на защиту",
    )
    png = render_fx_contour_png(snap, updated_label="07:31 МСК")
    assert png.startswith(b"\x89PNG\r\n\x1a\n")


def test_signal_llm_factory_and_metrics_state_work_without_globals() -> None:
    prev = signal_llm_factory._LLM_STATE["service"]
    sentinel = object()
    try:
        signal_llm_factory.set_global_llm_service(sentinel)  # type: ignore[arg-type]
        assert signal_llm_factory.get_global_llm_service() is sentinel
    finally:
        signal_llm_factory.set_global_llm_service(prev)

    metrics.observe_message(event_type="trade", outcome="ok")
    with metrics.timed_process_block():
        pass


def test_repo_48_selector_master_ruff_lock() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            f"--select={_MASTER_48_SELECT}",
            f"--ignore={_MASTER_IGNORE}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"48-selector ruff failed:\n{result.stdout}\n{result.stderr}"
