"""Batch 125 tests: batched ClickHouse fetch_intraday_series_multi (LIMIT BY) & service wiring."""

from __future__ import annotations

from datetime import datetime, timezone

from tinvest_signal_engine.services.market_pulse import ClickHouseMoexStatsAdapter
from tinvest_signal_engine.services.visual_card_service import _fetch_intraday_series_batch


def _make_adapter() -> ClickHouseMoexStatsAdapter:
    return ClickHouseMoexStatsAdapter(
        base_url="http://127.0.0.1:8123",
        database="signal_engine",
        username="u",
        password="p",
    )


def test_fetch_intraday_series_multi_single_query_and_chronological_order() -> None:
    adapter = _make_adapter()
    queries: list[str] = []
    fallbacks: list[str] = []

    def fake_query(sql: str) -> list[dict[str, object]]:
        queries.append(sql)
        return [
            {"instrument_id": "SBER_TQBR", "bucket_utc": "2026-12-18 15:30:00", "close_px": 272.0},
            {"instrument_id": "SBER_TQBR", "bucket_utc": "2026-12-18 15:00:00", "close_px": 270.0},
            {"instrument_id": "GAZP_TQBR", "bucket_utc": "2026-12-18 15:30:00", "close_px": 131.0},
            {"instrument_id": "GAZP_TQBR", "bucket_utc": "2026-12-18 15:00:00", "close_px": 130.0},
            {"instrument_id": "LKOH_TQBR", "bucket_utc": "2026-12-18 15:00:00", "close_px": 7000.0},
        ]

    def fake_single(ticker: str, **_: object) -> tuple[str, list[dict[str, object]]]:
        fallbacks.append(ticker)
        return f"{ticker}_SPBFUT", []

    adapter._query_json = fake_query  # type: ignore[method-assign]
    adapter.fetch_intraday_series = fake_single  # type: ignore[method-assign]
    try:
        res = adapter.fetch_intraday_series_multi(
            ("SBER", "GAZP", "SBER", "LKOH", "RTKM"),
            hours=84,
            bucket_minutes=30,
            limit=140,
            at=datetime(2026, 12, 18, 16, 0, tzinfo=timezone.utc),
        )
    finally:
        adapter.close()

    assert len(queries) == 1
    assert "LIMIT 140 BY instrument_id" in queries[0]
    assert fallbacks == []  # 4-char missing stock RTKM must NOT trigger single-ticker fallback
    assert res["SBER"][0] == "SBER_TQBR"
    assert [r["bucket_utc"] for r in res["SBER"][1]] == [
        "2026-12-18 15:00:00",
        "2026-12-18 15:30:00",
    ]
    assert res["GAZP"][0] == "GAZP_TQBR"
    assert res["LKOH"][0] == "LKOH_TQBR"
    assert res["RTKM"] == ("RTKM", [])


def test_fetch_intraday_series_multi_falls_back_for_short_futures_root() -> None:
    adapter = _make_adapter()
    fallbacks: list[str] = []

    def fake_query(_sql: str) -> list[dict[str, object]]:
        return [{"instrument_id": "SBER_TQBR", "bucket_utc": "2026-12-18 15:00:00", "close_px": 270.0}]

    def fake_single(ticker: str, **_: object) -> tuple[str, list[dict[str, object]]]:
        fallbacks.append(ticker)
        return "GDH7_SPBFUT", [{"instrument_id": "GDH7_SPBFUT", "bucket_utc": "2026-12-18 15:00:00", "close_px": 3678.0}]

    adapter._query_json = fake_query  # type: ignore[method-assign]
    adapter.fetch_intraday_series = fake_single  # type: ignore[method-assign]
    try:
        res = adapter.fetch_intraday_series_multi(
            ("SBER", "GD"),
            hours=24,
            bucket_minutes=15,
            limit=40,
            at=datetime(2026, 12, 18, 16, 0, tzinfo=timezone.utc),
        )
    finally:
        adapter.close()

    assert fallbacks == ["GD"]
    assert res["SBER"][0] == "SBER_TQBR"
    assert res["GD"][0] == "GDH7_SPBFUT"


def test_fetch_intraday_series_multi_empty_and_error_fail_safe() -> None:
    adapter = _make_adapter()
    called = False

    def boom(_sql: str) -> list[dict[str, object]]:
        nonlocal called
        called = True
        raise RuntimeError("CH down")

    adapter._query_json = boom  # type: ignore[method-assign]
    try:
        assert adapter.fetch_intraday_series_multi(()) == {}
        assert called is False
        res = adapter.fetch_intraday_series_multi(("SBER", "GAZP"))
        assert called is True
        assert res == {"SBER": ("SBER", []), "GAZP": ("GAZP", [])}
    finally:
        adapter.close()


def test_fetch_intraday_series_batch_prefers_multi_and_falls_back_seq() -> None:
    class _MultiAdapter:
        def __init__(self) -> None:
            self.multi_calls: list[list[str]] = []

        def fetch_intraday_series_multi(self, tickers, **_):
            self.multi_calls.append(list(tickers))
            return {t: (f"{t}_TQBR", [{"close_px": 1.0}]) for t in tickers}

        def fetch_intraday_series(self, ticker, **_):
            raise AssertionError(f"Should not call single fetch for {ticker}")

    class _SeqAdapter:
        def __init__(self) -> None:
            self.calls: list[str] = []

        def fetch_intraday_series(self, ticker, **_):
            self.calls.append(ticker)
            return f"{ticker}_TQBR", [{"close_px": 2.0}]

    ma = _MultiAdapter()
    r_multi = _fetch_intraday_series_batch(ma, ("SBER", "GAZP", "SBER"), hours=24, bucket_minutes=15, limit=50)
    assert ma.multi_calls == [["SBER", "GAZP"]]
    assert list(r_multi.keys()) == ["SBER", "GAZP"]

    sa = _SeqAdapter()
    r_seq = _fetch_intraday_series_batch(sa, ("LKOH", "GMKN"), hours=24, bucket_minutes=15, limit=50)
    assert sa.calls == ["LKOH", "GMKN"]
    assert list(r_seq.keys()) == ["LKOH", "GMKN"]
