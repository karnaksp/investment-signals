"""Batch 87 tests: NewsHub dedupe & BM->BR matching, rollover-safe /fx & W4 curve, compass/divergence HTML."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, date, datetime, timedelta

from tinvest_signal_engine.adapters.news_hub import (
    RedisNewsHubStore,
)
from tinvest_signal_engine.domain.divergence_radar import (
    DivergenceItem,
    DivergenceRadarSnapshot,
    format_divergence_radar_html,
)
from tinvest_signal_engine.domain.futures_curve_view import (
    build_futures_curves,
    normalize_curve_root,
    parse_forts_contract,
    resolve_futures_curve,
)
from tinvest_signal_engine.domain.fx_contour import (
    compute_fx_contour_snapshot,
    format_fx_contour_html,
)
from tinvest_signal_engine.domain.market_regime import (
    EquityRegime,
    FxContourRegime,
    GlobalQuote,
    MarketRegimeSnapshot,
    MoexSessionPhase,
    format_market_compass_html,
)
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
)


class _FakePipeline:
    def __init__(self, r) -> None:
        self._r = r
        self._ops = []

    def hset(self, k, f, v):
        self._ops.append(("hset", k, f, v))
        return self

    def zadd(self, k, mapping):
        self._ops.append(("zadd", k, mapping))
        return self

    def expire(self, k, s):
        del k, s
        return self

    def zremrangebyrank(self, k, s, e):
        del k, s, e
        return self

    def zrem(self, k, *members):
        del k, members
        return self

    def hdel(self, k, *fields):
        del k, fields
        return self

    def execute(self):
        for op in self._ops:
            if op[0] == "hset":
                self._r.hashes.setdefault(op[1], {})[op[2]] = op[3]
            elif op[0] == "zadd":
                z = self._r.zsets.setdefault(op[1], {})
                z.update(op[2])
        self._ops.clear()


class _FakeRedis:
    def __init__(self) -> None:
        self.hashes: dict[str, dict[str, str]] = {}
        self.zsets: dict[str, dict[str, float]] = {}
        self.queried_keys: list[str] = []

    def pipeline(self):
        return _FakePipeline(self)

    def hget(self, k, f):
        return self.hashes.get(k, {}).get(f)

    def hmget(self, k, fields):
        h = self.hashes.get(k, {})
        return [h.get(f) for f in fields]

    def zcard(self, k):
        return len(self.zsets.get(k, {}))

    def zrange(self, k, start, end):
        items = sorted(self.zsets.get(k, {}).items(), key=lambda x: x[1])
        return [m for m, _ in items[start : end + 1]]

    def zrevrange(self, k, start, end):
        items = sorted(self.zsets.get(k, {}).items(), key=lambda x: x[1], reverse=True)
        return [m for m, _ in items[start : end + 1]]

    def zrevrangebyscore(self, k, _max, min_s, start=0, num=5):
        self.queried_keys.append(k)
        items = [
            (m, s) for m, s in self.zsets.get(k, {}).items() if s >= min_s
        ]
        items.sort(key=lambda x: x[1], reverse=True)
        return [m for m, _ in items[start : start + num]]


def _make_cluster(cid: str, title: str, ts: datetime, tickers: tuple[str, ...] = ()) -> NewsCluster:
    return NewsCluster(
        cluster_id=cid,
        title=title,
        summary="summary",
        category=NewsEventCategory.CBR_RATE_FX,
        impact_score=80,
        tickers=tickers,
        sources=("Prime",),
        url="https://example.com/" + cid,
        published_at=ts,
        sentiment="NEUTRAL",
    )


def test_newshub_bm_reads_br_and_alias_and_merges_within_36h_across_80() -> None:
    rc = _FakeRedis()
    store = RedisNewsHubStore(rc)
    now = datetime.now(tz=UTC)

    # Seed Brent cluster under BR and verify BMF7 lookup finds it
    br_c = _make_cluster("br1", "Brent нефть растет на решении ОПЕК+", now, tickers=("BR",))
    store.upsert_cluster(br_c)
    arts = store.get_recent_news("BMF7", max_age_hours=24)
    assert len(arts) == 1
    assert "news:ticker:BR" in rc.queried_keys

    # Alias lookup YNDX queries YDEX
    store.get_recent_news("YNDX", max_age_hours=24)
    assert "news:ticker:YDEX" in rc.queried_keys

    # Dedupe across 35 newer clusters and 24h age gap
    base_title = "Набиуллина назвала условие для дальнейшего снижения ключевой ставки"
    older = _make_cluster("old_cbr", base_title, now - timedelta(hours=24))
    store.upsert_cluster(older)
    for i in range(35):
        filler = _make_cluster(
            f"f_{i}",
            f"Уникальная корпоративная новость номер {i} про отчетность сектора {i}",
            now - timedelta(minutes=i + 1),
        )
        store.upsert_cluster(filler)

    dup = _make_cluster("new_cbr", base_title, now)
    merged = store.upsert_cluster(dup)
    assert merged.cluster_id == "old_cbr"


def test_fx_contour_skips_expired_contracts_and_zero_safe_html() -> None:
    prices = {
        "SIZ6_SPBFUT": {"last": 80000.0},  # expired 2026-12-17
        "SIH7_SPBFUT": {"last": 85000.0},  # active Mar 2027
        "CRH7_SPBFUT": {"last": 12.60},
    }
    quotes = [GlobalQuote(symbol="CNY=X", label_ru="USD/CNY", price=7.10)]
    snap = compute_fx_contour_snapshot(prices, quotes, today=date(2026, 12, 19))
    assert snap.si_contract == "SIH7"

    # Zero-safe HTML formatting check
    snap_zero = replace(snap, spread_si_vs_cny_pct=-0.001, spread_gold_vs_si_pct=-0.002)
    html_out = format_fx_contour_html(snap_zero)
    assert "-0.00%" not in html_out
    assert "0.00%" in html_out


def test_wheat_w4_curve_parsing_and_alias() -> None:
    parsed = parse_forts_contract("W4Z6_SPBFUT", ref_date=date(2026, 12, 19))
    assert parsed is not None
    assert parsed[0] == "W4"
    assert parsed[1] == "W4Z6"
    assert normalize_curve_root("WHEAT") == "W4"

    prices = {
        "W4Z6_SPBFUT": {"last": 17000.0},
        "W4F7_SPBFUT": {"last": 17300.0},
        "W4G7_SPBFUT": {"last": 17550.0},
    }
    curves = build_futures_curves(prices, today=date(2026, 12, 19))
    curve = resolve_futures_curve(curves, "WHEAT")
    assert curve is not None
    assert len(curve.points) == 3
    assert [p.contract for p in curve.points] == ["W4Z6", "W4F7", "W4G7"]
    assert "Пшеница" in curve.title_ru


def test_compass_and_divergence_html_escape_and_zero_safe() -> None:
    snap = MarketRegimeSnapshot(
        captured_at=datetime(2026, 12, 19, 12, 0, tzinfo=UTC),
        session_phase=MoexSessionPhase.CLOSED,
        equity_regime=EquityRegime.THIN_SESSION,
        fx_contour_regime=FxContourRegime.FX_NEUTRAL,
        imoex_change_pct=-0.001,
        rub_change_pct=-0.002,
    )
    html_c = format_market_compass_html(
        snap,
        global_quotes=(GlobalQuote(symbol="ES=F", label_ru="S&P 500", price=6000.0, change_pct=-0.001),),
    )
    assert "S&amp;P 500" in html_c
    assert "-0.00%" not in html_c
    assert "0.00%" in html_c

    div = DivergenceRadarSnapshot(
        global_moex=(DivergenceItem("global_moex", "Gold vs GDH7", -0.001, 0.0, -0.001, "test"),),
        fx_exporters=(),
        ord_pref=(),
    )
    html_d = format_divergence_radar_html(div)
    assert "-0.00%" not in html_d
    assert "0.00%" in html_d
