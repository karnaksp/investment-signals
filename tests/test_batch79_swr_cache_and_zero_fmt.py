"""Unit tests for Batch 79 (Stages 323-326): 24h SWR cache, 30d->7d/14d slice fallback & zero-safe /fx+/basis+/pairs."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import time

from tinvest_signal_engine.adapters.visual_cards import (
    render_basis_card_png,
    render_key_levels_png,
    render_pairs_card_png,
)
from tinvest_signal_engine.domain.moex_analytics_views import BasisRow, PairSpreadRow
from tinvest_signal_engine.services import visual_card_service as vcs


def test_swr_constants_are_24h_ttl_and_10m_fresh() -> None:
    assert vcs._OBS_REDIS_TTL_SECONDS == 86_400
    assert vcs._OBS_FRESH_TTL_SECONDS == 600.0


def test_decode_obs_envelope_filters_by_min_detected_at() -> None:
    now = datetime.now(timezone.utc)
    recent = (now - timedelta(days=2)).isoformat()
    old = (now - timedelta(days=20)).isoformat()
    raw = json.dumps(
        {
            "ts": time.time(),
            "obs": [
                {
                    "signal_id": "s1",
                    "ticker": "SBER",
                    "instrument_id": "SBER_TQBR",
                    "signal_type": "price_jump",
                    "direction": "long",
                    "detected_at": recent,
                    "entry_price": 270.0,
                    "best_return_pct": 1.2,
                    "best_horizon_seconds": 300,
                },
                {
                    "signal_id": "s2",
                    "ticker": "GAZP",
                    "instrument_id": "GAZP_TQBR",
                    "signal_type": "price_jump",
                    "direction": "short",
                    "detected_at": old,
                    "entry_price": 135.0,
                    "best_return_pct": 0.8,
                    "best_horizon_seconds": 300,
                },
            ],
        }
    )
    all_obs, ts = vcs._decode_obs_envelope(raw)
    assert len(all_obs) == 2 and ts is not None
    sliced, _ = vcs._decode_obs_envelope(raw, min_detected_at=now - timedelta(days=7))
    assert [o.signal_id for o in sliced] == ["s1"]


def test_load_obs_slices_30d_cache_when_7d_misses(monkeypatch) -> None:
    now = datetime.now(timezone.utc)
    env_30 = json.dumps(
        {
            "ts": time.time(),
            "obs": [
                {
                    "signal_id": "r1",
                    "ticker": "SBER",
                    "instrument_id": "SBER_TQBR",
                    "signal_type": "price_jump",
                    "direction": "long",
                    "detected_at": (now - timedelta(days=1)).isoformat(),
                    "entry_price": 270.0,
                    "best_return_pct": 1.5,
                    "best_horizon_seconds": 600,
                },
                {
                    "signal_id": "o1",
                    "ticker": "LKOH",
                    "instrument_id": "LKOH_TQBR",
                    "signal_type": "price_jump",
                    "direction": "short",
                    "detected_at": (now - timedelta(days=18)).isoformat(),
                    "entry_price": 7000.0,
                    "best_return_pct": 0.6,
                    "best_horizon_seconds": 600,
                },
            ],
        }
    )

    class _FakeRedis:
        def get(self, key: str):
            return env_30 if key == "stats:channel_perf:obs:30d" else None

    refreshed: list[int] = []
    monkeypatch.setattr(vcs, "build_redis_client", lambda: _FakeRedis())
    monkeypatch.setattr(vcs, "_schedule_obs_swr_refresh", lambda d: refreshed.append(d))
    monkeypatch.setattr(
        vcs,
        "_fetch_and_cache_channel_perf_observations",
        lambda **kw: (_ for _ in ()).throw(AssertionError("should not fetch synchronously!")),
    )

    out = vcs._load_channel_perf_observations(days=7)
    assert [o.signal_id for o in out] == ["r1"]
    assert refreshed == [7]


def test_basis_pairs_and_levels_png_render_flat_values() -> None:
    b_rows = (
        BasisRow("USD/RUB", "SIH7", 85032.5, "USDRUBF", 85030.0, 0.3, ""),
        BasisRow("Золото", "GDH7", 3747.0, "GLDRUBF", 3700.0, 127.0, ""),
    )
    b_png = render_basis_card_png(b_rows, session_label="CLOSED", updated_label="21:55 МСК")
    assert b_png[:8] == b"\x89PNG\r\n\x1a\n" and len(b_png) > 10_000

    p_rows = (
        PairSpreadRow("SBER/SBERP", "SBER", 270.5, "SBERP", 271.0, 0.998, -0.001, 0.0, -0.2),
    )
    p_png = render_pairs_card_png(p_rows, session_label="CLOSED", updated_label="21:55 МСК")
    assert p_png[:8] == b"\x89PNG\r\n\x1a\n" and len(p_png) > 10_000

    lv_png = render_key_levels_png(
        {"SBER_TQBR": {"pdh": 272.0, "pdl": 268.0, "last": 270.5}},
        prices_map={"SBER_TQBR": {"last": 270.5, "change_pct": 0.0}},
        updated_label="21:55 МСК",
    )
    assert lv_png[:8] == b"\x89PNG\r\n\x1a\n" and len(lv_png) > 10_000
