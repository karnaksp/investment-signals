from datetime import datetime, timezone

from tinvest_signal_engine.instruments import InstrumentMetadata
from tinvest_signal_engine.services.ingestor import _recovery_trade_event


def test_recovered_trade_is_deterministic_and_cannot_emit_realtime_signal() -> None:
    metadata = InstrumentMetadata(
        instrument_id="SBER_TQBR",
        ticker="SBER",
        class_code="TQBR",
        alias="sber",
        figi="BBG004730N88",
        uid="e6123145-9665-43e0-8413-cd61b8aa9b13",
        lot=10,
        currency="rub",
        name="Сбер Банк",
    )
    trade = {
        "time": datetime(2026, 7, 29, 5, 15, tzinfo=timezone.utc),
        "price": {"units": 276, "nano": 100_000_000},
        "quantity": 20,
        "direction": "TRADE_DIRECTION_BUY",
    }

    first = _recovery_trade_event(trade, metadata)
    second = _recovery_trade_event(trade, metadata)

    assert first.event_id == second.event_id
    assert first.event_type == "trade"
    assert first.source_time == trade["time"]
    assert first.payload["recovery_backfill"] is True


def test_stream_session_guard_forces_exit_when_stop_hangs() -> None:
    from datetime import datetime, timezone
    import threading
    from tinvest_signal_engine.application.ingestor_health import IngestorHealthTracker
    from tinvest_signal_engine.domain.market_schedule import MarketSchedule
    from tinvest_signal_engine.services.ingestor import _StreamSessionGuard

    class HangingStream:
        def __init__(self) -> None:
            self.stopped = threading.Event()

        def stop(self) -> None:
            self.stopped.set()

    class MemoryStore:
        def save(self, _snapshot) -> None:
            return None

    exited = threading.Event()
    stream = HangingStream()
    schedule = MarketSchedule.from_strings(
        timezone_name="Europe/Moscow",
        collection_start="07:00",
        collection_end="23:00",
        signal_start="07:15",
        signal_end="22:45",
    )
    active_utc = datetime(2026, 12, 14, 10, 0, tzinfo=timezone.utc)  # 13:00 MSK
    tracker = IngestorHealthTracker(
        store=MemoryStore(),
        clock=lambda: active_utc,
        stale_after_seconds=180,
    )
    guard = _StreamSessionGuard(
        stream=stream,
        tracker=tracker,
        schedule=schedule,
        stale_after_seconds=0,
        clock=lambda: active_utc,
        poll_interval_seconds=0.01,
        stop_grace_seconds=0.05,
        on_unresponsive_stop=exited.set,
    )
    guard.start()
    try:
        assert stream.stopped.wait(timeout=1.0)
        assert exited.wait(timeout=1.0)
    finally:
        guard.close()


def test_stream_session_guard_skips_exit_when_stream_closes_cleanly() -> None:
    from datetime import datetime, timezone
    import threading
    from tinvest_signal_engine.application.ingestor_health import IngestorHealthTracker
    from tinvest_signal_engine.domain.market_schedule import MarketSchedule
    from tinvest_signal_engine.services.ingestor import _StreamSessionGuard

    class MemoryStore:
        def save(self, _snapshot) -> None:
            return None

    exited = threading.Event()
    closed = threading.Event()

    class CleanStream:
        def stop(self) -> None:
            closed.set()

    schedule = MarketSchedule.from_strings(
        timezone_name="Europe/Moscow",
        collection_start="07:00",
        collection_end="23:00",
        signal_start="07:15",
        signal_end="22:45",
    )
    active_utc = datetime(2026, 12, 14, 10, 0, tzinfo=timezone.utc)
    tracker = IngestorHealthTracker(
        store=MemoryStore(),
        clock=lambda: active_utc,
        stale_after_seconds=180,
    )
    guard = _StreamSessionGuard(
        stream=CleanStream(),
        tracker=tracker,
        schedule=schedule,
        stale_after_seconds=0,
        clock=lambda: active_utc,
        poll_interval_seconds=0.01,
        stop_grace_seconds=0.5,
        on_unresponsive_stop=exited.set,
    )
    guard.start()
    assert closed.wait(timeout=1.0)
    guard.close()
    assert not exited.is_set()
