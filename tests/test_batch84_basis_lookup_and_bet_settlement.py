"""Batch 84 tests: /basis Brent+Gas term structure & GK root, _find_moex_entry, /bet settlement hardening."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from tinvest_signal_engine.domain.moex_analytics_views import (
    compute_basis_rows,
    format_basis_command_html,
    format_pairs_command_html,
)
from tinvest_signal_engine.services import shadow_evaluator as se
from tinvest_signal_engine.services.visual_card_service import _find_moex_entry


def test_compute_basis_rows_supports_gk_root_and_brent_gas_term_structure() -> None:
    prices = {
        "GKH7_SPBFUT": {"last": 1220.0, "change_pct": 0.5},
        "GMKN_TQBR": {"last": 120.0, "change_pct": 0.4},
        "BMF7_SPBFUT": {"last": 90.0, "change_pct": 0.2},
        "BMG7_SPBFUT": {"last": 91.5, "change_pct": 0.1},
        "NGZ6_SPBFUT": {"last": 3.55, "change_pct": -0.2},
        "NGF7_SPBFUT": {"last": 3.70, "change_pct": 0.0},
    }
    rows = compute_basis_rows(prices, today=date(2026, 12, 19))
    labels = {r.label: r for r in rows}

    assert "Норникель (фьюч vs акция)" in labels
    assert labels["Норникель (фьюч vs акция)"].front_ticker == "GKH7"

    assert "Нефть Brent (календ.)" in labels
    assert labels["Нефть Brent (календ.)"].ref_ticker == "BMF7"
    assert labels["Нефть Brent (календ.)"].front_ticker == "BMG7"

    assert "Газ NG (календ.)" in labels
    assert labels["Газ NG (календ.)"].ref_ticker == "NGZ6"
    assert labels["Газ NG (календ.)"].front_ticker == "NGF7"


def test_basis_and_pairs_html_zero_safe_formatting() -> None:
    prices = {
        "SIH7_SPBFUT": {"last": 85000.0, "change_pct": -0.001},
        "CRH7_SPBFUT": {"last": 12.6, "change_pct": 0.0},
        "SBER_TQBR": {"last": 300.0, "change_pct": -0.001},
        "SBERP_TQBR": {"last": 299.0, "change_pct": 0.001},
    }
    basis_html = format_basis_command_html(prices)
    pairs_html = format_pairs_command_html(prices)
    assert "-0.00%" not in basis_html
    assert "-0 б.п." not in basis_html
    assert "0.00%" in basis_html
    assert "-0.00%" not in pairs_html
    assert "-0 б.п." not in pairs_html
    assert "0 б.п." in pairs_html


def test_find_moex_entry_delegates_to_lookup_moex_record() -> None:
    mapping = {
        "BMF7_SPBFUT": {"last": 90.5},
        "YDEX_TQBR": {"last": 4050.0},
        "X5_TQBR": {"last": 2900.0},
        "HEAD_TQBR": {"last": 3600.0},
        "GDH7_SPBFUT": {"last": 2890.0},
        "NGF7_SPBFUT": {"last": 4.0},
        "NGZ6_SPBFUT": {"last": 3.6},
    }
    assert _find_moex_entry(mapping, "BR")[0] == "BMF7"
    assert _find_moex_entry(mapping, "YNDX")[0] == "YDEX"
    assert _find_moex_entry(mapping, "FIVE")[0] == "X5"
    assert _find_moex_entry(mapping, "HHRU")[0] == "HEAD"
    assert _find_moex_entry(mapping, "GOLD")[0] == "GDH7"
    assert _find_moex_entry(mapping, "NG")[0] == "NGZ6"


def test_settle_prediction_rounds_escapes_html_zero_safe_and_drops_stale_zombies() -> None:
    now = datetime.now(tz=timezone.utc)
    rd_active_ok = SimpleNamespace(
        ticker="SBER",
        start_price=300.0,
        expires_at=(now - timedelta(minutes=5)).isoformat(),
        chat_id="123",
        thread_id=None,
        votes={"u1": ("<Trader&1>", "up")},
    )
    rd_zombie = SimpleNamespace(
        ticker="DEAD",
        start_price=10.0,
        expires_at=(now - timedelta(hours=30)).isoformat(),
        chat_id="123",
        thread_id=None,
        votes={},
    )
    rd_recent_unpriceable = SimpleNamespace(
        ticker="MISSING",
        start_price=10.0,
        expires_at=(now - timedelta(hours=2)).isoformat(),
        chat_id="123",
        thread_id=None,
        votes={},
    )

    saved_rounds: list = []
    sent_payloads: list[dict] = []

    class _FakeGamesStore:
        def __init__(self, _rc) -> None:
            pass

        def load_rounds(self):
            return [rd_active_ok, rd_zombie, rd_recent_unpriceable]

        def record_score(self, **_kwargs) -> None:
            pass

        def save_rounds(self, rounds) -> None:
            saved_rounds.extend(rounds)

    class _FakeClient:
        def post(self, _url, json=None):
            sent_payloads.append(json)
            return MagicMock(status_code=200)

        def close(self) -> None:
            pass

    class _FakeRedis:
        def get(self, key: str):
            if key == se.KEY_MOEX_PRICES:
                return json.dumps({"SBER_TQBR": {"last": 299.997}}).encode()
            return None

    with (
        patch.dict("os.environ", {"TELEGRAM_BOT_TOKEN": "tok"}),
        patch("tinvest_signal_engine.adapters.redis_market_games.RedisMarketGamesStore", _FakeGamesStore),
        patch("tinvest_signal_engine.adapters.delivery_senders.telegram_http_client", return_value=_FakeClient()),
    ):
        settled = se.settle_prediction_rounds_once(_FakeRedis())

    assert settled == 1
    assert len(sent_payloads) == 1
    txt = sent_payloads[0]["text"]
    assert "&lt;Trader&amp;1&gt;" in txt
    assert "-0.00%" not in txt
    assert "0.00%" in txt
    # Zombie (>24h unpriceable) dropped; recent (<24h unpriceable) retained
    assert [r.ticker for r in saved_rounds] == ["MISSING"]
