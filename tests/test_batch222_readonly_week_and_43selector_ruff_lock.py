"""Batch 222 tests (Stages 895-898): pure read-only /week scorecard & 43-selector EXE Ruff lock."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

from tinvest_signal_engine.adapters import redis_paper_trading
from tinvest_signal_engine.services import visual_card_service as vcs

_ROOT = Path(__file__).resolve().parents[1]
_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
_MASTER_43_SELECT = (
    "W,F,E4,E7,E9,TID,Q,FIX,TD,N,EXE,PERF,C4,FURB,B,SIM,PIE,RET,RSE,T10,YTT,ICN,SLOT,FLY,"
    "ISC,LOG,DTZ,ASYNC,G,FA,A,PYI,INT,NPY,PD,AIR,DJ,ERA,PGH,TRY300,PT,RUF,UP"
)
_MASTER_IGNORE = "N818,PT018,RUF001,RUF002,RUF003,RUF100"


class _FakeRedis:
    def get(self, _key: str) -> None:
        return None

    def set(self, *_args: object, **_kwargs: object) -> None:
        raise AssertionError("build_weekly_scorecard_card must not write to Redis")


def test_weekly_scorecard_card_is_strictly_readonly_without_paper_account(monkeypatch) -> None:
    def fail_get_or_create(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("must not write phantom paper account to Redis")

    def fake_redis() -> _FakeRedis:
        return _FakeRedis()

    def empty_dict(*_args: object, **_kwargs: object) -> dict[str, object]:
        return {}

    def empty_list(*_args: object, **_kwargs: object) -> list[object]:
        return []

    monkeypatch.setattr(vcs, "build_redis_client", fake_redis)
    monkeypatch.setattr(vcs, "_load_dict", empty_dict)
    monkeypatch.setattr(redis_paper_trading.RedisPaperTradingStore, "get_or_create", fail_get_or_create)
    monkeypatch.setattr(redis_paper_trading.RedisPaperTradingStore, "load_all", empty_dict)
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.redis_market_games.RedisMarketGamesStore.load_scores",
        empty_dict,
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.redis_price_alerts.RedisPriceAlertStore.load",
        empty_list,
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.redis_trade_journal.RedisTradeJournalStore.load",
        empty_list,
    )

    res = vcs.build_weekly_scorecard_card(user_id="new-user", user_name="Тест")
    assert res is not None
    png, caption, kb = res
    assert png.startswith(_PNG_MAGIC)
    assert "Ваша неделя" in caption
    assert kb is not None


def test_43_selector_master_ruff_gate_with_exe_zero_repo_wide() -> None:
    proc = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            f"--select={_MASTER_43_SELECT}",
            f"--ignore={_MASTER_IGNORE}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"43-selector Ruff gate failed:\n{proc.stdout}\n{proc.stderr}"
