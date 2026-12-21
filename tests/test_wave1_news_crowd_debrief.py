"""Unit tests for Wave 1: News Speed, Flow Anomalies, T-Bank Pulse Crowd, and Signal Debrief."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import httpx

from tinvest_signal_engine.adapters.news_hub import (
    KEY_NEWS_SPEED,
    RedisNewsHubStore,
)
from tinvest_signal_engine.adapters.tbank_pulse_crowd import (
    TBankPulseCrowdAdapter,
)
from tinvest_signal_engine.domain.news_flow_anomaly import (
    detect_priced_in_news,
    evaluate_silent_move_badge,
    format_news_flow_anomalies_html,
)
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
)
from tinvest_signal_engine.domain.news_speed import (
    compute_merge_speed_delta,
    format_news_speed_html,
    rank_news_speed_stats,
)
from tinvest_signal_engine.domain.pulse_crowd import (
    format_crowd_signal_badge,
    format_pulse_crowd_html,
    score_pulse_crowd_posts,
)
from tinvest_signal_engine.domain.signal_lifecycle import (
    SignalFollowupRecord,
    format_signal_debrief_html,
    update_followup_telemetry,
)
from tinvest_signal_engine.domain.telegram_callbacks import (
    build_quiz_vote_keyboard,
    build_signal_action_keyboard,
    parse_callback_data,
)


class _FakePipe:
    def __init__(self, redis_obj: _FakeRedis) -> None:
        self._r = redis_obj
        self._ops: list[tuple[str, tuple]] = []

    def hset(self, key: str, field: str, val: str) -> None:
        self._ops.append(("hset", (key, field, val)))

    def zadd(self, key: str, mapping: dict) -> None:
        self._ops.append(("zadd", (key, mapping)))

    def zremrangebyrank(self, *_args) -> None:
        return None

    def expire(self, *_args) -> None:
        return None

    def execute(self) -> None:
        for op, args in self._ops:
            if op == "hset":
                self._r.hset(*args)
            elif op == "zadd":
                self._r.zadd(*args)
        self._ops.clear()


class _FakeRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.hashes: dict[str, dict[str, str]] = {}
        self.zsets: dict[str, dict[str, float]] = {}

    def get(self, key: str):
        return self.kv.get(key)

    def set(self, key: str, val: str, ex: int | None = None) -> None:
        del ex
        self.kv[key] = val

    def hget(self, key: str, field: str):
        return self.hashes.get(key, {}).get(field)

    def hset(self, key: str, field: str, val: str) -> None:
        self.hashes.setdefault(key, {})[field] = val

    def hgetall(self, key: str) -> dict[str, str]:
        return dict(self.hashes.get(key, {}))

    def zadd(self, key: str, mapping: dict) -> None:
        self.zsets.setdefault(key, {}).update(mapping)

    def zcard(self, key: str) -> int:
        return len(self.zsets.get(key, {}))

    def zrevrange(self, key: str, start: int, stop: int) -> list[str]:
        items = sorted(self.zsets.get(key, {}).items(), key=lambda x: x[1], reverse=True)
        return [k for k, _ in items[start : stop + 1]]

    def hmget(self, key: str, fields: list[str]) -> list[str | None]:
        h = self.hashes.get(key, {})
        return [h.get(f) for f in fields]

    def expire(self, *_args) -> None:
        return None

    def pipeline(self) -> _FakePipe:
        return _FakePipe(self)


def test_news_speed_tracking_and_leaderboard() -> None:
    t0 = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    t1 = t0 + timedelta(seconds=180)
    assert compute_merge_speed_delta(("TG_MarketTwits",), t0, "Interfax", t1) == ("TG_MarketTwits", "Interfax", 180.0)
    assert compute_merge_speed_delta(("Interfax",), t1, "TG_MarketTwits", t0) == ("TG_MarketTwits", "Interfax", 180.0)
    assert compute_merge_speed_delta(("Interfax",), t0, "Interfax", t1) is None

    rc = _FakeRedis()
    store = RedisNewsHubStore(rc)
    c1 = NewsCluster(
        cluster_id="cid1",
        title="Газпром объявил о дивидендах за год",
        summary="",
        published_at=t0,
        category=NewsEventCategory.DIVIDENDS,
        sentiment="POSITIVE",
        impact_score=80,
        tickers=("GAZP",),
        sources=("TG_MarketTwits",),
    )
    c2 = NewsCluster(
        cluster_id="cid1",
        title="Газпром объявил о дивидендах за год",
        summary="",
        published_at=t1,
        category=NewsEventCategory.DIVIDENDS,
        sentiment="POSITIVE",
        impact_score=85,
        tickers=("GAZP",),
        sources=("Interfax",),
    )
    store.upsert_cluster(c1)
    store.upsert_cluster(c2)
    assert KEY_NEWS_SPEED in rc.hashes
    ranked = rank_news_speed_stats(store.load_speed_stats())
    assert ranked[0].source == "TG_MarketTwits"
    assert ranked[0].wins == 1
    assert ranked[1].source == "Interfax"
    assert ranked[1].losses == 1
    assert ranked[1].avg_lag_sec == 180.0
    html_out = format_news_speed_html(ranked)
    assert "TG_MarketTwits" in html_out
    assert "100%" in html_out


def test_news_flow_anomalies_silent_and_priced_in() -> None:
    assert evaluate_silent_move_badge(ticker="SBER", price_change_pct=1.1, volume_ratio=1.2, recent_news_count=0) != ""
    assert evaluate_silent_move_badge(ticker="SBER", price_change_pct=0.2, volume_ratio=3.0, recent_news_count=0) != ""
    assert evaluate_silent_move_badge(ticker="SBER", price_change_pct=1.5, volume_ratio=3.0, recent_news_count=1) == ""
    assert evaluate_silent_move_badge(ticker="SBER", price_change_pct=0.2, volume_ratio=1.1, recent_news_count=0) == ""

    now = datetime(2026, 12, 20, 12, 30, tzinfo=UTC)
    fresh_pos = NewsCluster(
        cluster_id="p1",
        title="Сбербанк повысил прогноз чистой прибыли",
        summary="",
        published_at=now - timedelta(minutes=20),
        category=NewsEventCategory.EARNINGS_RSBU_IFRS,
        sentiment="POSITIVE",
        impact_score=82,
        tickers=("SBER",),
        sources=("Interfax",),
    )
    anoms = detect_priced_in_news([fresh_pos], {"SBER_TQBR": {"change_5m_pct": -0.1, "change_pct": -0.2}}, now=now)
    assert len(anoms) == 1
    assert anoms[0].kind == "PRICED_IN"
    assert anoms[0].ticker == "SBER"
    html_out = format_news_flow_anomalies_html(anoms)
    assert "уже в цене" in html_out


def test_pulse_crowd_scoring_and_adapter() -> None:
    now = datetime(2026, 12, 20, 14, 0, tzinfo=UTC)
    bull_posts = [
        ("Ракета! Лонг докупил, летим вверх на иксы!", now - timedelta(minutes=10)),
        ("Беру еще лонг, выкуп и рост точно будут!", now - timedelta(minutes=20)),
        ("Заходите в игру Квизи от Т-Банка #реклама", now - timedelta(minutes=5)),
    ]
    snap = score_pulse_crowd_posts("SBER", bull_posts, price_change_pct=-0.8, now=now)
    assert snap.posts_1h == 2
    assert snap.euphoria_score >= 72
    assert snap.divergence_signal == "CONTRARIAN_SHORT"
    assert "ШОРТ" in format_crowd_signal_badge(snap)
    assert "SBER" in format_pulse_crowd_html([snap])

    payload = json.dumps({
        "payload": {
            "items": [
                {"inserted": (now - timedelta(minutes=12)).isoformat(), "content": {"text": "Обвал, слив, шорт, падаем на дно!"}},
                {"inserted": (now - timedelta(minutes=18)).isoformat(), "content": {"text": "Льют жестко, убыток, продал всё"}},
            ]
        }
    }).encode("utf-8")
    adapter = TBankPulseCrowdAdapter(
        tickers=("GAZP",),
        client=httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200, content=payload))),
    )
    rc = _FakeRedis()
    rc.set("market:moex:prices", json.dumps({"GAZP_TQBR": {"change_pct": 1.1}}))
    res = adapter.refresh_in_redis(rc, now=now)
    assert "GAZP" in res
    assert res["GAZP"].divergence_signal == "CONTRARIAN_LONG"


def test_signal_debrief_mfe_mae_atr_stop_and_callbacks() -> None:
    t0 = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    rec = SignalFollowupRecord(
        signal_id="s1",
        ticker="LKOH",
        instrument_id="LKOH_TQBR",
        signal_type="bull_trap_short",
        direction="short",
        entry_price=7000.0,
        chat_id="-1001",
        message_id=42,
        opened_at=t0,
        stop_price=7050.0,
    )
    rec = update_followup_telemetry(rec, current_price=7030.0, now=t0 + timedelta(minutes=5))
    assert rec.atr_stop_hit is False
    rec = update_followup_telemetry(rec, current_price=6940.0, now=t0 + timedelta(minutes=16))
    assert rec.ret_15m_bps is not None
    assert rec.ret_15m_bps > 0
    assert rec.mfe_bps > 0
    assert rec.mae_bps < 0
    assert rec.post_status == "WORKED_OUT"
    html_out = format_signal_debrief_html(rec)
    assert "MFE" in html_out
    assert "MAE" in html_out
    assert "выдержал ✅" in html_out

    kb = build_signal_action_keyboard("LKOH", include_debrief=True)
    assert kb is not None
    flat = [b["callback_data"] for row in kb["inline_keyboard"] for b in row]  # type: ignore[index]
    assert "sig:debrief:LKOH" in flat
    act = parse_callback_data("sig:debrief:LKOH")
    assert act is not None
    assert act.kind == "sig"
    assert act.action == "debrief"
    assert act.arg1 == "LKOH"

    qkb = build_quiz_vote_keyboard("qz123")
    qact = parse_callback_data(qkb["inline_keyboard"][0][0]["callback_data"])  # type: ignore[index]
    assert qact is not None
    assert qact.kind == "quiz"
    assert qact.arg1 == "qz123"
    assert qact.arg2 == "long"
