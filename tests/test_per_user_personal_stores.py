"""Tests for strict per-user isolation across profile, alerts, notes, and journal stores."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import httpx

from tinvest_signal_engine.adapters.redis_price_alerts import RedisPriceAlertStore
from tinvest_signal_engine.adapters.redis_trade_journal import RedisTradeJournalStore
from tinvest_signal_engine.adapters.redis_trader_notes import RedisTraderNotesStore
from tinvest_signal_engine.adapters.redis_trader_profile import RedisTraderProfileStore
from tinvest_signal_engine.adapters.user_scope import active_user_scope
from tinvest_signal_engine.domain.price_alerts import PriceAlert
from tinvest_signal_engine.domain.trade_journal import ClosedTrade
from tinvest_signal_engine.domain.trader_notes import TraderNote
from tinvest_signal_engine.domain.trader_profile import ManualPosition, TraderProfile
from tinvest_signal_engine.services import shadow_evaluator, trader_copilot_service

if TYPE_CHECKING:
    from pathlib import Path


class _FakeRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.sets: dict[str, set[str]] = {}

    def get(self, key: str) -> str | None:
        return self.kv.get(key)

    def set(self, key: str, value: str, ex: int | None = None) -> None:
        del ex
        self.kv[key] = value

    def sadd(self, key: str, *values: str) -> None:
        self.sets.setdefault(key, set()).update(str(v) for v in values)

    def smembers(self, key: str) -> set[str]:
        return set(self.sets.get(key, set()))

    def scan_iter(self, match: str = "*", count: int = 100) -> list[str]:
        del count
        if match.endswith("*"):
            prefix = match[:-1]
            return [k for k in self.kv if k.startswith(prefix)]
        if "*" in match:
            head, tail = match.split("*", 1)
            return [k for k in self.kv if k.startswith(head) and k.endswith(tail)]
        return [k for k in self.kv if k == match]


def test_all_four_stores_are_isolated_per_user_and_preserve_legacy(tmp_path: Path) -> None:
    rc = _FakeRedis()
    p_mirror = str(tmp_path / "trader-profile.json")
    a_mirror = str(tmp_path / "price-alerts.json")
    j_mirror = str(tmp_path / "trade-journal.json")

    # Legacy default scope
    RedisTraderProfileStore(rc, backup_path=p_mirror).save(
        TraderProfile(watchlist=("SBER",), risk_rub=1000.0)
    )
    RedisPriceAlertStore(rc, mirror_path=a_mirror).save(
        (PriceAlert("a0", "SBER", "gt", 280.0, "-100", 3478, "2026-12-20T00:00:00+00:00"),)
    )
    RedisTraderNotesStore(rc).save((TraderNote("n0", "legacy note", "20.12 10:00"),))
    RedisTradeJournalStore(rc, mirror_path=j_mirror).append(
        ClosedTrade("SBER", "long", 270.0, 275.0, 1.85, "2026-12-19", "2026-12-20")
    )

    # User A (1001)
    with active_user_scope(1001):
        RedisTraderProfileStore(rc, backup_path=p_mirror).save(
            TraderProfile(
                watchlist=("GAZP",),
                positions=(ManualPosition("GAZP", "long", 130.0, "2026-12-20T09:00:00+00:00"),),
                risk_rub=5000.0,
            )
        )
        RedisPriceAlertStore(rc, mirror_path=a_mirror).save(
            (PriceAlert("a1", "GAZP", "gt", 135.0, "1001", None, "2026-12-20T00:00:00+00:00"),)
        )
        RedisTraderNotesStore(rc).save((TraderNote("n1", "GAZP дивы", "20.12 11:00"),))
        RedisTradeJournalStore(rc, mirror_path=j_mirror).append(
            ClosedTrade("GAZP", "long", 128.0, 132.0, 3.1, "2026-12-19", "2026-12-20")
        )

    # User B (2002)
    with active_user_scope(2002):
        RedisTraderProfileStore(rc, backup_path=p_mirror).save(
            TraderProfile(
                watchlist=("LKOH",),
                positions=(ManualPosition("LKOH", "short", 7000.0, "2026-12-20T09:00:00+00:00"),),
                risk_rub=2500.0,
            )
        )
        RedisPriceAlertStore(rc, mirror_path=a_mirror).save(
            (PriceAlert("a2", "LKOH", "lt", 6900.0, "-100", 3478, "2026-12-20T00:00:00+00:00"),)
        )
        RedisTraderNotesStore(rc).save((TraderNote("n2", "LKOH шорт", "20.12 12:00"),))
        RedisTradeJournalStore(rc, mirror_path=j_mirror).append(
            ClosedTrade("LKOH", "short", 7100.0, 7000.0, 1.4, "2026-12-19", "2026-12-20")
        )

    # Verify strict isolation via explicit user_id
    assert RedisTraderProfileStore(rc, backup_path=p_mirror).load().watchlist == ("SBER",)
    assert RedisTraderProfileStore(rc, user_id=1001, backup_path=p_mirror).load().watchlist == ("GAZP",)
    assert RedisTraderProfileStore(rc, user_id=2002, backup_path=p_mirror).load().watchlist == ("LKOH",)

    assert [a.ticker for a in RedisPriceAlertStore(rc, mirror_path=a_mirror).load()] == ["SBER"]
    assert [a.ticker for a in RedisPriceAlertStore(rc, user_id=1001, mirror_path=a_mirror).load()] == ["GAZP"]
    assert [a.ticker for a in RedisPriceAlertStore(rc, user_id=2002, mirror_path=a_mirror).load()] == ["LKOH"]

    assert [n.text for n in RedisTraderNotesStore(rc).load()] == ["legacy note"]
    assert [n.text for n in RedisTraderNotesStore(rc, user_id=1001).load()] == ["GAZP дивы"]
    assert [n.text for n in RedisTraderNotesStore(rc, user_id=2002).load()] == ["LKOH шорт"]

    assert [t.ticker for t in RedisTradeJournalStore(rc, mirror_path=j_mirror).load()] == ["SBER"]
    assert [t.ticker for t in RedisTradeJournalStore(rc, user_id=1001, mirror_path=j_mirror).load()] == ["GAZP"]
    assert [t.ticker for t in RedisTradeJournalStore(rc, user_id=2002, mirror_path=j_mirror).load()] == ["LKOH"]

    # Verify mirror files are separate per user
    assert (tmp_path / "trader-profile.json").is_file()
    assert (tmp_path / "trader-profile-u-1001.json").is_file()
    assert (tmp_path / "trader-profile-u-2002.json").is_file()
    assert (tmp_path / "price-alerts-u-1001.json").is_file()
    assert (tmp_path / "trade-journal-u-2002.json").is_file()

    # Verify list_user_scopes returns legacy + both users
    assert RedisPriceAlertStore(rc, mirror_path=a_mirror).list_user_scopes() == (None, "1001", "2002")


def test_check_price_alerts_once_fires_per_user_independently(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    rc = _FakeRedis()
    a_mirror = str(tmp_path / "price-alerts.json")
    monkeypatch.setenv("PRICE_ALERTS_PATH", a_mirror)
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "TEST_TOKEN")

    rc.set(
        "market:moex:prices",
        json.dumps(
            {
                "GAZP_TQBR": {"last": 140.0},
                "LKOH_TQBR": {"last": 6800.0},
            }
        ),
    )
    RedisPriceAlertStore(rc, user_id=1001).save(
        (
            PriceAlert("a1_hit", "GAZP", "gt", 135.0, "1001", None, "2026-12-20T00:00:00+00:00"),
            PriceAlert("a1_keep", "GAZP", "gt", 150.0, "1001", None, "2026-12-20T00:00:00+00:00"),
        )
    )
    RedisPriceAlertStore(rc, user_id=2002).save(
        (PriceAlert("a2_hit", "LKOH", "lt", 6900.0, "-100", 3478, "2026-12-20T00:00:00+00:00"),)
    )

    sent_payloads: list[dict[str, Any]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        sent_payloads.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 1}})

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        lambda: httpx.Client(transport=httpx.MockTransport(_handler)),
    )

    count = shadow_evaluator.check_price_alerts_once(rc)
    assert count == 2
    assert {(str(p["chat_id"]), p.get("message_thread_id")) for p in sent_payloads} == {
        ("1001", None),
        ("-100", 3478),
    }
    assert [a.alert_id for a in RedisPriceAlertStore(rc, user_id=1001).load()] == ["a1_keep"]
    assert RedisPriceAlertStore(rc, user_id=2002).load() == ()


def test_copilot_context_and_portfolio_cmd_follow_active_user(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    rc = _FakeRedis()
    monkeypatch.setenv("TRADER_PROFILE_PATH", str(tmp_path / "trader-profile.json"))
    monkeypatch.setenv("PRICE_ALERTS_PATH", str(tmp_path / "price-alerts.json"))
    monkeypatch.setenv("TRADE_JOURNAL_PATH", str(tmp_path / "trade-journal.json"))
    monkeypatch.setattr(
        "tinvest_signal_engine.services.market_pulse.build_redis_client",
        lambda: rc,
    )

    rc.set(
        "market:moex:prices",
        json.dumps(
            {
                "GAZP_TQBR": {"last": 135.0},
                "LKOH_TQBR": {"last": 6950.0},
            }
        ),
    )

    RedisTraderProfileStore(rc, user_id=1001).save(
        TraderProfile(
            watchlist=("GAZP",),
            positions=(ManualPosition("GAZP", "long", 130.0, "2026-12-20T09:00:00+00:00"),),
        )
    )
    RedisPriceAlertStore(rc, user_id=1001).save(
        (PriceAlert("a1", "GAZP", "gt", 140.0, "1001", None, "2026-12-20T00:00:00+00:00"),)
    )
    RedisTraderNotesStore(rc, user_id=1001).save((TraderNote("n1", "GAZP дивы", "20.12 11:00"),))
    RedisTradeJournalStore(rc, user_id=1001).append(
        ClosedTrade("GAZP", "long", 128.0, 132.0, 3.1, "2026-12-19", "2026-12-20")
    )

    RedisTraderProfileStore(rc, user_id=2002).save(
        TraderProfile(
            watchlist=("LKOH",),
            positions=(ManualPosition("LKOH", "short", 7000.0, "2026-12-20T09:00:00+00:00"),),
        )
    )

    ctx_a = trader_copilot_service._append_desk_live_context(None, user_id=1001) or ""  # noqa: SLF001
    ctx_b = trader_copilot_service._append_desk_live_context(None, user_id=2002) or ""  # noqa: SLF001
    ctx_new = trader_copilot_service._append_desk_live_context(None, user_id=3003) or ""  # noqa: SLF001

    assert "GAZP" in ctx_a
    assert "GAZP дивы" in ctx_a
    assert "1 закрытых сделок" in ctx_a
    assert "LKOH" not in ctx_a
    assert "LKOH" in ctx_b
    assert "GAZP" not in ctx_b
    assert "не подключён" in ctx_new
    assert "GAZP" not in ctx_new
    assert "LKOH" not in ctx_new

    with active_user_scope(1001):
        port_a = trader_copilot_service._render_zero_token_command("/portfolio", "/portfolio")  # noqa: SLF001
    with active_user_scope(2002):
        port_b = trader_copilot_service._render_zero_token_command("/portfolio", "/portfolio")  # noqa: SLF001

    assert "GAZP" in port_a
    assert "LKOH" not in port_a
    assert "LKOH" in port_b
    assert "GAZP" not in port_b
