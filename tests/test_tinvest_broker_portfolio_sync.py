"""Tests for T-Invest Read-Only broker portfolio vault, sync engine, and privacy guards."""

from __future__ import annotations

import stat
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Self

import pytest

from tinvest_signal_engine.adapters.redis_trade_journal import RedisTradeJournalStore
from tinvest_signal_engine.adapters.redis_trader_profile import (
    RedisTraderProfileStore,
)
from tinvest_signal_engine.adapters.tinvest_portfolio_sync import (
    sync_user_portfolio_once,
    validate_and_connect_tinvest_token,
)
from tinvest_signal_engine.adapters.tinvest_token_vault import (
    RedisTInvestBrokerStore,
    TokenVault,
)
from tinvest_signal_engine.domain.broker_portfolio import (
    BrokerAccountInfo,
    BrokerPortfolioSnapshot,
    BrokerPosition,
    diff_broker_portfolios,
    format_broker_portfolio_html,
    validate_read_only_accounts,
)
from tinvest_signal_engine.domain.telegram_commands import parse_zero_token_command

if TYPE_CHECKING:
    from pathlib import Path


class _FakeRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.sets: dict[str, set[str]] = {}
        self.hashes: dict[str, dict[str, str]] = {}

    def get(self, key: str) -> str | None:
        return self.kv.get(key)

    def set(self, key: str, value: str, ex: int | None = None) -> None:
        del ex
        self.kv[key] = value

    def delete(self, *keys: str) -> None:
        for k in keys:
            self.kv.pop(k, None)

    def sadd(self, key: str, *values: str) -> None:
        self.sets.setdefault(key, set()).update(str(v) for v in values)

    def srem(self, key: str, *values: str) -> None:
        bucket = self.sets.setdefault(key, set())
        for v in values:
            bucket.discard(str(v))

    def smembers(self, key: str) -> set[str]:
        return set(self.sets.get(key, set()))

    def hget(self, name: str, key: str) -> str | None:
        return self.hashes.get(name, {}).get(key)

    def hset(self, name: str, key: str, value: str) -> None:
        self.hashes.setdefault(name, {})[key] = value

    def expire(self, _name: str, _ttl: int) -> None:
        return None


def _q(units: int, nano: int = 0) -> Any:
    return SimpleNamespace(units=units, nano=nano, currency="rub")


class _FakeClient:
    def __init__(
        self,
        *,
        access_level: str = "ACCOUNT_ACCESS_LEVEL_READ_ONLY",
        positions: list[Any] | None = None,
    ) -> None:
        self._access = access_level
        self._positions = positions if positions is not None else []
        self.users = SimpleNamespace(
            get_accounts=lambda: SimpleNamespace(
                accounts=[
                    SimpleNamespace(
                        id="2241999999",
                        name="Основной",
                        type=SimpleNamespace(name="ACCOUNT_TYPE_TINKOFF"),
                        status=SimpleNamespace(name="ACCOUNT_STATUS_OPEN"),
                        access_level=SimpleNamespace(name=self._access),
                    )
                ]
            )
        )
        self.operations = SimpleNamespace(
            get_portfolio=lambda account_id: SimpleNamespace(  # noqa: ARG005
                total_amount_portfolio=_q(270500),
                total_amount_currencies=_q(50000),
                expected_yield=_q(4500),
                positions=self._positions,
            )
        )
        self.instruments = SimpleNamespace(
            get_instrument_by=lambda id_type, id: SimpleNamespace(  # noqa: A006, ARG005
                instrument=SimpleNamespace(
                    ticker="SBER",
                    name="Сбербанк",
                    instrument_type="share",
                )
            )
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_args: object) -> None:
        return None


def test_command_aliases_for_connect_and_disconnect() -> None:
    assert parse_zero_token_command("/connect") == "/connect"
    assert parse_zero_token_command("/tinvest") == "/connect"
    assert parse_zero_token_command("/broker") == "/connect"
    assert parse_zero_token_command("/disconnect") == "/disconnect"


def test_validate_read_only_accounts_strictly_rejects_full_access() -> None:
    ro_ok, _ = validate_read_only_accounts(
        (
            BrokerAccountInfo("1", "Main", "TINKOFF", "ACCOUNT_STATUS_OPEN", "ACCOUNT_ACCESS_LEVEL_READ_ONLY"),
            BrokerAccountInfo("2", "Hidden", "IIS", "ACCOUNT_STATUS_OPEN", "ACCOUNT_ACCESS_LEVEL_NO_ACCESS"),
        )
    )
    assert ro_ok is True

    fa_ok, fa_err = validate_read_only_accounts(
        (
            BrokerAccountInfo("1", "Main", "TINKOFF", "ACCOUNT_STATUS_OPEN", "ACCOUNT_ACCESS_LEVEL_READ_ONLY"),
            BrokerAccountInfo("2", "Trade", "TINKOFF", "ACCOUNT_STATUS_OPEN", "ACCOUNT_ACCESS_LEVEL_FULL_ACCESS"),
        )
    )
    assert fa_ok is False
    assert "Только чтение" in fa_err

    empty_ok, _ = validate_read_only_accounts(())
    assert empty_ok is False


def test_token_vault_roundtrip_aad_and_permissions(tmp_path: Path) -> None:
    key_file = tmp_path / ".tinvest-vault.key"
    vault = TokenVault(key_file=key_file)
    assert key_file.is_file()
    mode = stat.S_IMODE(key_file.stat().st_mode)
    assert mode == 0o600

    secret = "t.super_secret_readonly_token_value_123456"
    blob = vault.encrypt(secret, aad="1001")
    assert blob.startswith("v1:")
    assert secret not in blob
    assert vault.decrypt(blob, aad="1001") == secret

    # Wrong user_id AAD must fail authentication
    with pytest.raises(ValueError, match="authentication failed"):
        vault.decrypt(blob, aad="2002")

    # Tampered blob must fail authentication
    tampered = blob[:-2] + ("AA" if not blob.endswith("AA") else "BB")
    with pytest.raises(ValueError, match="authentication failed"):
        vault.decrypt(tampered, aad="1001")


def test_diff_and_privacy_masking() -> None:
    pos_open = BrokerPosition(
        "1", "Main", "BBG004730N88", "uid1", "SBER", "Сбербанк", "share", "long",
        100.0, 265.0, 270.0, 500.0, 1.89, 27000.0,
    )
    pos_more = BrokerPosition(
        "1", "Main", "BBG004730N88", "uid1", "SBER", "Сбербанк", "share", "long",
        150.0, 266.0, 271.0, 750.0, 1.88, 40650.0,
    )
    s0 = BrokerPortfolioSnapshot("1001", (), (), 50000.0, 50000.0, 0.0, "2026-12-20T10:00:00+00:00")
    s1 = BrokerPortfolioSnapshot("1001", (), (pos_open,), 77000.0, 50000.0, 500.0, "2026-12-20T10:01:00+00:00")
    s2 = BrokerPortfolioSnapshot("1001", (), (pos_more,), 90650.0, 50000.0, 750.0, "2026-12-20T10:02:00+00:00")
    s3 = BrokerPortfolioSnapshot("1001", (), (), 90650.0, 90650.0, 750.0, "2026-12-20T10:03:00+00:00")

    assert [c.kind for c in diff_broker_portfolios(s0, s1)] == ["OPENED"]
    assert [c.kind for c in diff_broker_portfolios(s1, s2)] == ["INCREASED"]
    assert [c.kind for c in diff_broker_portfolios(s2, s1)] == ["REDUCED"]
    assert [c.kind for c in diff_broker_portfolios(s2, s3)] == ["CLOSED"]

    dm_html = format_broker_portfolio_html(s2, is_private_chat=True)
    grp_html = format_broker_portfolio_html(s2, is_private_chat=False)
    assert "90 650.00 ₽" in dm_html
    assert "150" in dm_html
    assert "90 650" not in grp_html
    assert "150" not in grp_html
    assert "не публикуются в общем чате" in grp_html


def test_validate_connect_sync_mirror_and_disconnect(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    rc = _FakeRedis()
    monkeypatch.setenv("TRADER_PROFILE_PATH", str(tmp_path / "trader-profile.json"))
    monkeypatch.setenv("TRADE_JOURNAL_PATH", str(tmp_path / "trade-journal.json"))
    vault = TokenVault(key_file=tmp_path / ".vault.key")
    store = RedisTInvestBrokerStore(rc, vault=vault, config_dir=tmp_path)

    # 1. Full Access token must be rejected and NEVER persisted
    ok_fa, err_fa, snap_fa = validate_and_connect_tinvest_token(
        token="t.full_access_token_1234567890",
        user_id=1001,
        chat_id=1001,
        user_name="Alice",
        store=store,
        redis_client=rc,
        client_factory=lambda _t: _FakeClient(access_level="ACCOUNT_ACCESS_LEVEL_FULL_ACCESS"),
    )
    assert ok_fa is False
    assert snap_fa is None
    assert "Только чтение" in err_fa
    assert store.load_connection(1001) is None

    # 2. Valid Read-Only token connects, encrypts, mirrors to TraderProfile & logs closed trades
    raw_pos = SimpleNamespace(
        figi="BBG004730N88",
        instrument_uid="uid-sber",
        instrument_type="share",
        quantity=_q(100),
        average_position_price=_q(265),
        current_price=_q(270),
        expected_yield=_q(500),
    )
    ok_ro, _, snap1 = validate_and_connect_tinvest_token(
        token="t.readonly_token_1234567890",
        user_id=1001,
        chat_id=1001,
        user_name="Alice",
        store=store,
        redis_client=rc,
        client_factory=lambda _t: _FakeClient(positions=[raw_pos]),
    )
    assert ok_ro is True
    assert snap1 is not None
    assert len(snap1.positions) == 1
    assert "t.readonly_token_1234567890" not in rc.kv["tinvest:broker:u:1001"]
    assert RedisTraderProfileStore(rc, user_id=1001).load().positions[0].ticker == "SBER"

    # Closing position records ClosedTrade automatically into user's journal
    snap2, changes = sync_user_portfolio_once(
        user_id=1001,
        store=store,
        redis_client=rc,
        client_factory=lambda _t: _FakeClient(positions=[]),
    )
    assert snap2 is not None
    assert [c.kind for c in changes] == ["CLOSED"]
    assert [t.ticker for t in RedisTradeJournalStore(rc, user_id=1001).load()] == ["SBER"]

    # Disconnect wipes connection, snapshot, and mirrored positions
    assert store.delete_connection(1001) is True
    assert store.load_connection(1001) is None
    assert store.load_snapshot(1001) is None
    assert RedisTraderProfileStore(rc, user_id=1001).load().positions == ()
