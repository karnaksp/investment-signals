"""Regression audit for production, signal math, security, and cross-venue fixes."""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from tinvest_signal_engine.adapters.http_url_safety import validate_http_url
from tinvest_signal_engine.adapters.okx_venue_adapter import _safe_float
from tinvest_signal_engine.adapters.tinvest_futures_catalog import TInvestFuturesCatalog
from tinvest_signal_engine.adapters.tinvest_token_vault import TokenVault
from tinvest_signal_engine.adapters.tradingview_scanner_adapter import _opt_num
from tinvest_signal_engine.adapters.xml_safety import parse_safe_xml_root
from tinvest_signal_engine.admin_http_guard import (
    _MAX_RATE_LIMIT_KEYS,
    AdminApiRateLimiter,
    admin_client_ip,
)
from tinvest_signal_engine.domain.market_regime import GlobalQuote
from tinvest_signal_engine.domain.preopen_gap_predictor import (
    build_preopen_gap_forecasts,
)
from tinvest_signal_engine.domain.shadow_evaluation import (
    is_thin_session_blocked_signal,
)
from tinvest_signal_engine.domain.signal_lifecycle import (
    TrackedSignal,
    evaluate_tracked_signal,
)
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.services import api as api_module
from tinvest_signal_engine.services.weekend_quiz_service import (
    check_and_resolve_due_quiz_once,
)
from tinvest_signal_engine.signal_locale import build_plain_explanation_ru
from tinvest_signal_engine.signal_quality import compute_signal_quality


def _make_signal(
    *,
    signal_type: str = "volume_spike",
    z_score: float = 4.0,
    payload: dict | None = None,
) -> TriggerSignal:
    return TriggerSignal(
        signal_id="sig-test-1",
        detected_at=datetime(2026, 12, 23, 10, 0, tzinfo=UTC),
        instrument_id="SBER_TQBR",
        ticker="SBER",
        class_code="TQBR",
        alias="SBER",
        source_event_type="trade",
        signal_type=signal_type,
        severity=2,
        metric_value=10.0,
        baseline_value=2.0,
        z_score=z_score,
        window_seconds=60,
        summary="test",
        payload=payload or {},
    )


def test_admin_client_ip_rejects_spoofed_xff_from_public_client() -> None:
    req = SimpleNamespace(
        client=SimpleNamespace(host="93.184.216.34"),
        headers={"x-forwarded-for": "127.0.0.1, 10.0.0.1"},
    )
    assert admin_client_ip(req) == "93.184.216.34"

    trusted_req = SimpleNamespace(
        client=SimpleNamespace(host="127.0.0.1"),
        headers={"x-forwarded-for": "203.0.113.5, 93.184.216.42, 10.0.0.5"},
    )
    assert admin_client_ip(trusted_req) == "93.184.216.42"


def test_admin_rate_limiter_bounds_keys() -> None:
    limiter = AdminApiRateLimiter(max_per_minute=100)
    for i in range(_MAX_RATE_LIMIT_KEYS + 50):
        limiter.allow(f"ip-{i}")
    assert len(limiter._hits) <= _MAX_RATE_LIMIT_KEYS


def test_xml_safety_rejects_utf16_bom_and_null_bytes() -> None:
    for payload in (
        b"\xff\xfe<\x00r\x00s\x00s\x00/\x00>\x00",
        b"\xfe\xff\x00<\x00r\x00s\x00s\x00/\x00>",
        b"\xff\xfe\x00\x00<rss/>",
        b"<rss>\x00</rss>",
    ):
        with pytest.raises(ValueError, match=r"Forbidden XML encoding|null byte"):
            parse_safe_xml_root(payload)


def test_http_url_safety_rejects_control_chars_whitespace_and_missing_host() -> None:
    for bad in (
        "",
        "https://example.com/\r\nX-Injected: 1",
        "https://example.com/a b",
        "https:///no-host",
        "ftp://example.com/file",
    ):
        with pytest.raises(ValueError, match=r"Invalid control|Unsupported URL"):
            validate_http_url(bad)
    assert validate_http_url("https://example.com/ok") == "https://example.com/ok"


def test_token_vault_fails_fast_on_corrupted_short_key(tmp_path) -> None:
    key_file = tmp_path / "vault.key"
    key_file.write_text("AAAA", encoding="utf-8")
    with pytest.raises(RuntimeError, match="corrupted or too short"):
        TokenVault(key_file=key_file)
    assert key_file.read_text(encoding="utf-8") == "AAAA"


def test_signal_quality_handles_nan_and_inf() -> None:
    for bad_z in (float("nan"), float("inf"), float("-inf")):
        sig = _make_signal(signal_type="volume_spike", z_score=bad_z)
        res = compute_signal_quality(sig)
        score = res["quality_score"]
        assert isinstance(score, int)
        assert 0 <= score <= 100


def test_signal_locale_spoofing_bid_pull_uses_dedicated_text() -> None:
    sig = _make_signal(signal_type="orderbook_spoofing_bid_pull", z_score=4.2)
    txt = build_plain_explanation_ru(sig)
    assert "Снятие крупной стены бида" in txt


def test_thin_session_block_respects_msk_timezone_without_double_shift() -> None:
    dt_midday_utc = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    assert not is_thin_session_blocked_signal("bull_trap_short", dt_midday_utc)

    dt_evening_utc = datetime(2026, 12, 23, 17, 30, tzinfo=UTC)
    assert is_thin_session_blocked_signal("bull_trap_short", dt_evening_utc)

    msk_tz = timezone(timedelta(hours=3))
    assert not is_thin_session_blocked_signal(
        "bull_trap_short", dt_midday_utc.astimezone(msk_tz)
    )
    assert is_thin_session_blocked_signal(
        "bull_trap_short", dt_evening_utc.astimezone(msk_tz)
    )


def test_breakeven_exit_reports_actual_gap_pnl() -> None:
    opened = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    tracked = TrackedSignal(
        signal_id="s1",
        ticker="SBER",
        instrument_id="SBER_TQBR",
        signal_type="breakout_long",
        direction="long",
        entry_price=100.0,
        stop_price=100.0,
        target_price=102.0,
        chat_id="1",
        message_id=10,
        message_thread_id=None,
        opened_at=opened,
        status="OPEN",
        breakeven_notified=True,
        dynamic_exit_mode=True,
        peak_return_pct=0.15,
    )
    closed, upd = evaluate_tracked_signal(
        tracked,
        current_price=99.5,
        now=opened + timedelta(minutes=20),
    )
    assert closed.status == "CLOSED"
    assert upd is not None
    assert upd.kind == "BREAKEVEN_EXIT"
    assert upd.return_pct == pytest.approx(-0.5, abs=1e-6)


def test_okx_tradingview_and_preopen_gap_reject_non_finite_and_zero() -> None:
    assert _safe_float(float("nan"), default=-1.0) == -1.0
    assert _safe_float(float("inf"), default=-1.0) == -1.0
    bool_val = True
    assert _safe_float(bool_val, default=-1.0) == -1.0
    assert _opt_num(float("nan")) is None
    assert _opt_num(float("inf")) is None
    assert _opt_num(bool_val) is None

    quotes = [
        GlobalQuote(
            symbol="BZ=F",
            label_ru="Brent",
            price=90.0,
            change_pct=0.0,
            captured_at=datetime(2026, 12, 23, 6, 0, tzinfo=UTC),
        ),
        GlobalQuote(
            symbol="GC=F",
            label_ru="Gold",
            price=3600.0,
            change_pct=float("nan"),
            captured_at=datetime(2026, 12, 23, 6, 0, tzinfo=UTC),
        ),
    ]
    assert build_preopen_gap_forecasts(quotes, min_move_pct=0.0, always_show_top=True) == ()


def test_weekend_quiz_handles_none_redis_and_http_500() -> None:
    assert check_and_resolve_due_quiz_once(None, telegram_token="tok") is False

    fake_rc = MagicMock()
    past_iso = (datetime.now(tz=UTC) - timedelta(hours=1)).isoformat()
    fake_rc.get.return_value = (
        '{"quiz_id":"q1","status":"OPEN","ticker":"SBER","direction":"long",'
        '"prompt":"p","chat_id":1,"message_id":2,'
        f'"created_at":"{past_iso}","resolve_at":"{past_iso}",'
        '"actual_outcome":"UP","actual_move_pct":1.5}'
    )
    fake_rc.hgetall.return_value = {}
    fake_http = MagicMock()
    fake_http.post.return_value = SimpleNamespace(status_code=500, text="err")
    with patch(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        return_value=fake_http,
    ):
        res = check_and_resolve_due_quiz_once(fake_rc, telegram_token="tok")
    assert res is False
    fake_http.close.assert_called_once()
    assert not any("RESOLVED" in str(call.args) for call in fake_rc.set.call_args_list)


def test_futures_catalog_filters_before_slicing_and_uses_candle_fallback() -> None:
    from tinvest_signal_engine.domain.futures_universe import FutureWatchSpec

    now = datetime(2026, 12, 23, 1, 30, tzinfo=UTC)
    expiring = SimpleNamespace(
        ticker="BRZ6",
        class_code="SPBFUT",
        basic_asset="BR",
        name="Brent Dec",
        figi="F1",
        uid="U_EXP",
        expiration_date=now + timedelta(days=2),
        api_trade_available_flag=True,
        buy_available_flag=True,
        sell_available_flag=True,
    )
    active = SimpleNamespace(
        ticker="BRF7",
        class_code="SPBFUT",
        basic_asset="BR",
        name="Brent Jan",
        figi="F2",
        uid="U_ACT",
        expiration_date=now + timedelta(days=30),
        api_trade_available_flag=True,
        buy_available_flag=True,
        sell_available_flag=True,
    )
    fake_client = MagicMock()
    fake_client.__enter__.return_value = fake_client
    fake_client.instruments.futures.return_value = SimpleNamespace(
        instruments=[expiring, active]
    )
    fake_client.market_data.get_order_book.return_value = SimpleNamespace(
        bids=[], asks=[]
    )
    fake_client.market_data.get_candles.return_value = SimpleNamespace(
        candles=[SimpleNamespace(volume=1500)]
    )

    spec = FutureWatchSpec(
        alias="BR",
        basic_asset="BR",
        roll_before_expiry_days=5,
        max_candidates=1,
        chain_depth=1,
        include_expiring_contract=False,
    )
    catalog = TInvestFuturesCatalog("tok")
    with patch(
        "tinvest_signal_engine.adapters.tinvest_futures_catalog.Client",
        return_value=fake_client,
    ):
        contracts = catalog.list_contracts((spec,), now=now)
    by_uid = {c.uid: c for c in contracts}
    assert by_uid["U_EXP"].bid_lots + by_uid["U_EXP"].ask_lots == 0
    assert by_uid["U_ACT"].bid_lots + by_uid["U_ACT"].ask_lots > 0
    assert math.isfinite(by_uid["U_ACT"].bid_lots + by_uid["U_ACT"].ask_lots)


def test_api_override_toggle_fail_closed_on_redis_type_error(monkeypatch) -> None:
    monkeypatch.setenv("ADMIN_API_TOKEN", "secret-token")
    fake_rc = MagicMock()
    fake_rc.get.return_value = None
    fake_rc.hgetall.return_value = {}
    fake_rc.type.side_effect = RuntimeError("redis blip")

    app = api_module.create_app()
    app.state.settings = SimpleNamespace(
        admin_api_token="secret-token",
        admin_api_allowed_ips=(),
        admin_api_rate_limit_per_min=120,
    )
    client = TestClient(app)
    with patch(
        "tinvest_signal_engine.services.market_pulse.build_redis_client",
        return_value=fake_rc,
    ):
        resp = client.post(
            "/admin/api/detectors/toggle",
            headers={"X-Admin-Token": "secret-token"},
            json={
                "detector_id": "volume_spike",
                "mode": "SHADOW",
                "reason": "audit test",
            },
        )
    assert resp.status_code == 503
    fake_rc.set.assert_not_called()


def test_api_csv_export_escapes_formula_prefixes(monkeypatch) -> None:
    monkeypatch.setenv("ADMIN_API_TOKEN", "secret-token")
    fake_rows = [
        {
            "signal_id": "=CMD|' /C calc'!A0",
            "detected_at": "2026-12-23T10:00:00+00:00",
            "instrument_id": "SBER_TQBR",
            "ticker": "+SBER",
            "signal_type": "-volume_spike",
            "severity": 2,
            "z_score": 4.0,
            "quality_score": 80,
            "delivery_status": "delivered",
            "delivery_reason": "ok",
            "summary": "@HYPERLINK('https://evil.example')",
            "admin_feedback_label": "",
            "payload": {},
        }
    ]
    fake_store = MagicMock()
    fake_store.fetch_admin_signals_page.return_value = (fake_rows, 1)
    app = api_module.create_app()
    app.state.settings = SimpleNamespace(
        admin_api_token="secret-token",
        admin_api_allowed_ips=(),
        admin_api_rate_limit_per_min=120,
    )
    app.state.signal_store = fake_store
    client = TestClient(app)
    resp = client.get(
        "/admin/api/signals/export.csv",
        headers={"X-Admin-Token": "secret-token"},
    )
    assert resp.status_code == 200
    body = resp.text
    assert "'=CMD" in body
    assert "'+SBER" in body
    assert "'-volume_spike" in body
    assert "'@HYPERLINK" in body
