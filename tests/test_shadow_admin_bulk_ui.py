"""Tests for Shadow Lab sorting/filtering/multi-select UI and bulk detector action API."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient

from tinvest_signal_engine.domain.detector_overrides_control import (
    MAX_BULK_DETECTOR_IDS,
    validate_bulk_detector_action,
)
from tinvest_signal_engine.services import api as api_module


class _FakePipe:
    def __init__(self, rc: _FakeRedis) -> None:
        self._rc = rc
        self._ops: list[tuple] = []

    def lpush(self, key: str, value: str) -> _FakePipe:
        self._ops.append(("lpush", key, value))
        return self

    def ltrim(self, key: str, start: int, end: int) -> _FakePipe:
        self._ops.append(("ltrim", key, start, end))
        return self

    def expire(self, key: str, ttl: int) -> _FakePipe:
        self._ops.append(("expire", key, ttl))
        return self

    def execute(self) -> list[bool]:
        for op in self._ops:
            if op[0] == "lpush":
                self._rc.lpush(op[1], op[2])
            elif op[0] == "ltrim":
                self._rc.ltrim(op[1], op[2], op[3])
            elif op[0] == "expire":
                self._rc.expire(op[1], op[2])
        self._ops.clear()
        return [True]


class _FakeRedis:
    def __init__(self) -> None:
        self.hashes: dict[str, dict[bytes, bytes]] = {}
        self.strings: dict[str, bytes] = {}
        self.lists: dict[str, list[bytes]] = {}
        self.calls: list[tuple] = []

    def type(self, key: str) -> bytes:
        if key in self.hashes:
            return b"hash"
        if key in self.strings:
            return b"string"
        if key in self.lists:
            return b"list"
        return b"none"

    def hgetall(self, key: str) -> dict[bytes, bytes]:
        return dict(self.hashes.get(key, {}))

    def hget(self, key: str, field: str) -> bytes | None:
        return self.hashes.get(key, {}).get(field.encode("utf-8"))

    def hset(self, key: str, field: str, value: str) -> int:
        self.calls.append(("hset", key, field, value))
        self.hashes.setdefault(key, {})[field.encode("utf-8")] = value.encode("utf-8")
        return 1

    def hdel(self, key: str, *fields: str) -> int:
        self.calls.append(("hdel", key, *fields))
        bucket = self.hashes.get(key, {})
        removed = 0
        for f in fields:
            if bucket.pop(f.encode("utf-8"), None) is not None:
                removed += 1
        return removed

    def get(self, key: str) -> bytes | None:
        return self.strings.get(key)

    def set(self, key: str, value: str, ex: int | None = None) -> bool:
        self.calls.append(("set", key))
        self.strings[key] = value.encode("utf-8")
        return True

    def lpush(self, key: str, value: str) -> int:
        self.lists.setdefault(key, []).insert(0, value.encode("utf-8"))
        return len(self.lists[key])

    def ltrim(self, key: str, start: int, end: int) -> bool:
        if key in self.lists:
            self.lists[key] = self.lists[key][start : end + 1]
        return True

    def lrange(self, key: str, start: int, end: int) -> list[bytes]:
        return self.lists.get(key, [])[start : end + 1]

    def expire(self, key: str, ttl: int) -> bool:
        return True

    def pipeline(self) -> _FakePipe:
        return _FakePipe(self)


def test_validate_bulk_detector_action_rules() -> None:
    cmd = validate_bulk_detector_action(
        detector_ids=["sig_a", " sig_b ", "sig_a"],
        action="live",
        scope="shadow",
        actor="tester",
        reason="batch promote",
    )
    assert cmd.detector_ids == ("sig_a", "sig_b")
    assert cmd.action == "LIVE"
    assert cmd.scope == "shadow"
    assert cmd.actor == "tester"
    assert cmd.reason == "batch promote"

    with pytest.raises(ValueError, match="non-empty"):
        validate_bulk_detector_action(detector_ids=[], action="OFF")
    with pytest.raises(ValueError, match="Unsupported action"):
        validate_bulk_detector_action(detector_ids=["sig_a"], action="DELETE")
    with pytest.raises(ValueError, match="Unsupported scope"):
        validate_bulk_detector_action(detector_ids=["sig_a"], action="OFF", scope="all")
    with pytest.raises(ValueError, match="Invalid detector_id"):
        validate_bulk_detector_action(detector_ids=["bad id!"], action="OFF")
    with pytest.raises(ValueError, match="Too many"):
        validate_bulk_detector_action(
            detector_ids=[f"det_{i}" for i in range(MAX_BULK_DETECTOR_IDS + 1)],
            action="SHADOW",
        )


def test_admin_bulk_toggle_endpoints_preserve_hashes_and_support_auto_and_recalibrate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rc = _FakeRedis()
    rc.hashes["shadow:manual:overrides"] = {
        b"sig_one": b"SHADOW",
        b"sig_keep": b"OFF",
    }
    rc.hashes["detector:manual:overrides"] = {
        b"sig_two": b"OFF",
    }

    mock_store = MagicMock()
    mock_store.ping.return_value = True
    mock_store.close = MagicMock()
    monkeypatch.setattr(
        api_module,
        "create_postgres_signal_store_with_retry",
        lambda *_args, **_kwargs: mock_store,
    )
    monkeypatch.setenv("ADMIN_API_RATE_LIMIT_PER_MINUTE", "0")
    monkeypatch.setenv("ADMIN_API_TOKEN", "test-token")
    monkeypatch.setattr("tinvest_signal_engine.services.market_pulse.build_redis_client", lambda: rc)

    app = api_module.create_app()
    headers = {"X-Admin-Token": "test-token"}
    with TestClient(app) as client:
        # Unauthorized fails closed
        r_unauth = client.post(
            "/admin/api/detectors/bulk-toggle",
            json={"detector_ids": ["sig_one"], "action": "LIVE"},
        )
        assert r_unauth.status_code in {401, 403}

        # Bad payload returns 400
        r_bad = client.post(
            "/admin/api/detectors/bulk-toggle",
            headers=headers,
            json={"detector_ids": [], "action": "LIVE"},
        )
        assert r_bad.status_code == 400

        # Bulk LIVE preserves hash type and clears opposite-scope split-brain
        r_live = client.post(
            "/admin/api/detectors/bulk-toggle",
            headers=headers,
            json={
                "detector_ids": ["sig_one", "sig_two"],
                "scope": "shadow",
                "action": "LIVE",
                "reason": "bulk test",
            },
        )
        assert r_live.status_code == 200
        assert r_live.json()["updated"] == 2
        assert rc.hashes["shadow:manual:overrides"][b"sig_one"] == b"LIVE"
        assert rc.hashes["shadow:manual:overrides"][b"sig_two"] == b"LIVE"
        assert rc.hashes["shadow:manual:overrides"][b"sig_keep"] == b"OFF"
        assert b"sig_two" not in rc.hashes["detector:manual:overrides"]
        assert not any(c[0] == "set" for c in rc.calls)

        # Bulk AUTO removes overrides from both scopes
        r_auto = client.post(
            "/admin/api/detectors/bulk-toggle",
            headers=headers,
            json={"detector_ids": ["sig_one", "sig_two"], "scope": "shadow", "action": "AUTO"},
        )
        assert r_auto.status_code == 200
        assert b"sig_one" not in rc.hashes["shadow:manual:overrides"]
        assert b"sig_two" not in rc.hashes["shadow:manual:overrides"]
        assert rc.hashes["shadow:manual:overrides"][b"sig_keep"] == b"OFF"

        # Bulk RECALIBRATE writes recalibration record + transition without deleting sig_keep
        r_rec = client.post(
            "/admin/api/detectors/bulk-toggle",
            headers=headers,
            json={
                "detector_ids": ["sig_keep"],
                "scope": "shadow",
                "action": "RECALIBRATE",
                "reason": "tuned params",
            },
        )
        assert r_rec.status_code == 200
        assert rc.hashes["shadow:manual:overrides"][b"sig_keep"] == b"OFF"
        assert b"sig_keep" in rc.hashes["shadow:recalibrations:v1"]
        rec = json.loads(rc.hashes["shadow:recalibrations:v1"][b"sig_keep"].decode("utf-8"))
        assert rec["note"] == "tuned params"
        assert len(rc.lists["shadow:transitions:log:v1"]) >= 1
        assert len(rc.lists["cockpit:detector:audit"]) >= 5


def test_shadow_admin_static_ui_invariants() -> None:
    root = Path(__file__).resolve().parents[1] / "src" / "tinvest_signal_engine" / "static"
    js_path = root / "admin_app.js"
    html_path = root / "admin.html"
    js = js_path.read_text(encoding="utf-8")
    html = html_path.read_text(encoding="utf-8")

    # JS syntax check
    proc = subprocess.run(["node", "--check", str(js_path)], capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr

    # Sorting, filtering, presets, shift-click range select, bulk actions, AUTO reset
    for needle in (
        "/admin/api/detectors/bulk-toggle",
        "data-sort-field",
        "data-sh-preset",
        "data-chk-id",
        "ev.shiftKey",
        'data-bulk-action="AUTO"',
        'data-bulk-action="RECALIBRATE"',
        "shadow:recalibrations",
        "Последние авто-переходы (Lifecycle)",
    ):
        if needle == "shadow:recalibrations":
            assert "data.recalibrations" in js
        else:
            assert needle in js, f"Missing {needle!r} in admin_app.js"

    for css_cls in (".shadow-toolbar", ".bulk-bar", "th.sortable", "tr.is-selected", ".table-scroll"):
        assert css_cls in html, f"Missing {css_cls!r} in admin.html"
