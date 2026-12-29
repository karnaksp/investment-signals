from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from io import BytesIO
from threading import Event
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlparse
from uuid import UUID

import pytest
from kafka.errors import CommitFailedError

from tinvest_signal_engine.adapters.clickhouse_reference_ticks import (
    ClickHouseReferenceTickReader,
    ClickHouseReferenceTickStore,
)
from tinvest_signal_engine.adapters.clickhouse_resilience import (
    BoundedExponentialBackoff,
    TransientClickHouseError,
)
from tinvest_signal_engine.adapters.kafka_reference_ticks import (
    ReferenceTickKafkaRuntime,
    build_reference_tick_consumer,
)
from tinvest_signal_engine.application.reference_ticks import ReferenceTickProcessor
from tinvest_signal_engine.domain.reference_ticks import ReferenceTick

EVENT_ID = "fd56ea27-aeb3-47f1-b038-182f747f5aa2"
NOW_TEXT = "2026-07-10T09:30:00+00:00"


class _Response:
    def __init__(self, payload: bytes = b"") -> None:
        self._payload = payload

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return None

    def read(self) -> bytes:
        return self._payload


def test_clickhouse_store_uses_parameterized_idempotent_insert(monkeypatch) -> None:
    captured = {}

    def fake_urlopen(request, *, timeout):
        captured["request"] = request
        captured["timeout"] = timeout
        return _Response()

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.clickhouse_reference_ticks.urlopen",
        fake_urlopen,
    )
    store = ClickHouseReferenceTickStore(
        base_url="http://clickhouse:8123",
        database="signal_engine",
        username="writer",
        password="secret",
    )
    store.persist(
        ReferenceTick(
            instrument_id="SBER_TQBR",
            event_at=datetime.fromisoformat(NOW_TEXT),
            received_at=datetime.fromisoformat(NOW_TEXT),
            event_id=UUID(EVENT_ID),
            source_kind="trade",
            trade_price=Decimal("312.123456789"),
            has_trade=True,
        )
    )

    request = captured["request"]
    query = parse_qs(urlparse(request.full_url).query)
    sql = request.data.decode("utf-8")
    assert "WHERE NOT EXISTS" in sql
    assert EVENT_ID not in sql
    assert query["param_event_id"] == [EVENT_ID]
    assert query["param_trade_price"] == ["312.123456789"]
    assert request.headers["X-clickhouse-key"] == "secret"


def test_clickhouse_store_batches_ticks_into_one_insert(monkeypatch) -> None:
    captured = {}

    def fake_urlopen(request, *, timeout):
        captured["request"] = request
        captured["timeout"] = timeout
        return _Response()

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.clickhouse_reference_ticks.urlopen",
        fake_urlopen,
    )
    store = ClickHouseReferenceTickStore(
        base_url="http://clickhouse:8123",
        database="signal_engine",
        username="writer",
        password="secret",
    )
    tick = ReferenceTick(
        instrument_id="SBER_TQBR",
        event_at=datetime.fromisoformat(NOW_TEXT),
        received_at=datetime.fromisoformat(NOW_TEXT),
        event_id=UUID(EVENT_ID),
        source_kind="trade",
        trade_price=Decimal("312.123456789"),
        has_trade=True,
    )

    store.persist_many((tick,))

    body = captured["request"].data.decode("utf-8")
    sql, row = body.split("FORMAT JSONEachRow\n", 1)
    assert "INSERT INTO market_reference_ticks" in sql
    assert "LEFT ANTI JOIN" in sql
    assert EVENT_ID not in sql
    parsed_row = json.loads(row)
    assert parsed_row["event_id"] == EVENT_ID
    assert parsed_row["trade_price"] == "312.123456789"
    assert parsed_row["event_at"] == "2026-07-10 09:30:00.000000"
    assert parsed_row["received_at"] == "2026-07-10 09:30:00.000000"
    query = parse_qs(urlparse(captured["request"].full_url).query)
    assert query["database"] == ["signal_engine"]
    assert query["date_time_input_format"] == ["best_effort"]
    assert query["param_batch_start"] == [NOW_TEXT]
    assert query["param_batch_end"] == [NOW_TEXT]
    assert query["param_batch_day"] == ["2026-07-10"]
    assert query["param_batch_instruments"] == ["['SBER_TQBR']"]
    assert "PREWHERE instrument_id IN" in sql
    assert "toDate(event_at) =" in sql
    assert "max_memory_usage = 536870912" in sql
    assert "async_insert = 1" in sql
    assert "wait_for_async_insert = 1" in sql


def test_clickhouse_store_deduplicates_batch_input_before_idempotent_insert(
    monkeypatch,
) -> None:
    requests = []
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.clickhouse_reference_ticks.urlopen",
        lambda request, _timeout=None, **_kw: requests.append(request) or _Response(),
    )
    store = ClickHouseReferenceTickStore(
        base_url="http://clickhouse:8123",
        database="signal_engine",
        username="writer",
        password="secret",
    )
    tick = ReferenceTick(
        instrument_id="SBER_TQBR",
        event_at=datetime.fromisoformat(NOW_TEXT),
        received_at=datetime.fromisoformat(NOW_TEXT),
        event_id=UUID(EVENT_ID),
        source_kind="trade",
        trade_price=Decimal("312.123456789"),
        has_trade=True,
    )

    store.persist_many((tick, tick))

    rows = requests[0].data.decode().split("FORMAT JSONEachRow\n", 1)[1]
    assert len(tuple(line for line in rows.splitlines() if line)) == 1


@pytest.mark.parametrize(
    ("failure", "reason_code"),
    [
        (
            HTTPError(
                "http://clickhouse:8123",
                500,
                "server error",
                {},
                BytesIO(),
            ),
            "http_500",
        ),
        (ConnectionResetError("reset"), "connection_unavailable"),
    ],
)
def test_clickhouse_store_classifies_transient_failures(
    monkeypatch,
    failure,
    reason_code,
) -> None:
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.clickhouse_reference_ticks.urlopen",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(failure),
    )
    store = ClickHouseReferenceTickStore(
        base_url="http://clickhouse:8123",
        database="signal_engine",
        username="writer",
        password="secret",
    )
    tick = ReferenceTick(
        instrument_id="SBER_TQBR",
        event_at=datetime.fromisoformat(NOW_TEXT),
        received_at=datetime.fromisoformat(NOW_TEXT),
        event_id=UUID(EVENT_ID),
        source_kind="trade",
        trade_price=Decimal("312.123456789"),
        has_trade=True,
    )

    with pytest.raises(TransientClickHouseError) as raised:
        store.persist_many((tick,))

    assert raised.value.reason_code == reason_code
    assert "secret" not in str(raised.value)


def test_clickhouse_reader_loads_bounded_reference_ticks(monkeypatch) -> None:
    captured = {}
    payload = (
        b'{"instrument_id":"SBER_TQBR","event_at":"2026-07-10T09:30:00.123456789Z",'
        b'"received_at":"2026-07-10T09:30:00.223456789Z",'
        b'"event_id":"fd56ea27-aeb3-47f1-b038-182f747f5aa2",'
        b'"source_kind":"orderbook","bid_price":"312.100000000",'
        b'"ask_price":"312.300000000","last_price":"0","trade_price":"0",'
        b'"bid_quantity":10,"ask_quantity":12,"has_valid_book":1,'
        b'"has_last_price":0,"has_trade":0}\n'
    )

    def fake_urlopen(request, *, timeout):
        captured["request"] = request
        captured["timeout"] = timeout
        return _Response(payload)

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.clickhouse_reference_ticks.urlopen",
        fake_urlopen,
    )
    start_at = datetime(2026, 7, 10, 9, 30, tzinfo=UTC)
    end_at = datetime(2026, 7, 10, 9, 35, tzinfo=UTC)

    ticks = ClickHouseReferenceTickReader(
        base_url="http://clickhouse:8123",
        database="signal_engine",
        username="reader",
        password="secret",
        limit=500,
    ).load(instrument_id="SBER_TQBR", start_at=start_at, end_at=end_at)

    request = captured["request"]
    query = parse_qs(urlparse(request.full_url).query)
    sql = request.data.decode("utf-8")
    assert "FORMAT JSONEachRow" in sql
    assert "market_reference_ticks" in sql
    assert EVENT_ID not in sql
    assert query["param_instrument_id"] == ["SBER_TQBR"]
    assert query["param_start_at"] == [start_at.isoformat()]
    assert query["param_end_at"] == [end_at.isoformat()]
    assert query["param_limit"] == ["500"]
    assert ticks == (
        ReferenceTick(
            instrument_id="SBER_TQBR",
            event_at=datetime(2026, 7, 10, 9, 30, 0, 123456, tzinfo=UTC),
            received_at=datetime(2026, 7, 10, 9, 30, 0, 223456, tzinfo=UTC),
            event_id=UUID(EVENT_ID),
            source_kind="orderbook",
            bid_price=Decimal("312.100000000"),
            ask_price=Decimal("312.300000000"),
            bid_quantity=10,
            ask_quantity=12,
            has_valid_book=True,
        ),
    )


@dataclass
class _Message:
    value: object
    topic: str = "marketdata.raw"
    partition: int = 1
    offset: int = 7


@dataclass
class _Consumer:
    messages: list[_Message]
    commits: list[object] = field(default_factory=list)
    closed: bool = False

    polled: bool = False

    def poll(self, *, timeout_ms: int, max_records: int):
        assert timeout_ms == 1_000
        assert max_records == 10_000
        if self.polled:
            raise KeyboardInterrupt
        self.polled = True
        return {"partition": self.messages}

    def commit(self, *, offsets) -> None:
        self.commits.append(offsets)

    def close(self) -> None:
        self.closed = True


@dataclass
class _Processor:
    failure: Exception | None = None
    events: list[object] = field(default_factory=list)

    def process_many(self, events) -> int:
        self.events.extend(events)
        if self.failure:
            raise self.failure
        return len(events)


@dataclass
class _RecoveryMetrics:
    attempts: list[dict[str, object]] = field(default_factory=list)

    def dependency_attempted(self, **values) -> None:
        self.attempts.append(values)


@dataclass
class _RecoveringStore:
    failures: int
    calls: int = 0
    stored: dict[UUID, ReferenceTick] = field(default_factory=dict)

    def persist_many(self, ticks) -> None:
        self.calls += 1
        if self.calls <= self.failures:
            raise TransientClickHouseError(
                operation="reference_tick_batch_insert",
                reason_code="http_500",
            )
        for tick in ticks:
            self.stored[tick.event_id] = tick


def _raw_trade() -> dict[str, object]:
    return {
        "event_id": EVENT_ID,
        "event_type": "trade",
        "instrument_id": "SBER_TQBR",
        "ticker": "SBER",
        "class_code": "TQBR",
        "alias": "sber",
        "lot": 10,
        "source_time": NOW_TEXT,
        "received_at": NOW_TEXT,
        "payload": {"quantity": 1, "price": {"units": 312, "nano": 0}},
    }


def test_kafka_runtime_commits_only_after_persistence() -> None:
    consumer = _Consumer([_Message(_raw_trade())])
    processor = _Processor()

    ReferenceTickKafkaRuntime(
        consumer=consumer,
        processor=processor,  # type: ignore[arg-type]
    ).run()

    assert len(processor.events) == 1
    committed = next(iter(consumer.commits[0].values()))
    assert committed.offset == 8
    assert consumer.closed is True


def test_kafka_commit_rebalance_is_reported_and_rejoined_without_crash() -> None:
    class _CommitLostConsumer(_Consumer):
        def commit(self, *, offsets) -> None:
            del offsets
            raise CommitFailedError

    @dataclass
    class _Health:
        failures: list[str] = field(default_factory=list)

        def heartbeat(self, *, force: bool = False) -> None:
            del force

        def succeeded(self, *, force: bool = False) -> None:
            del force

        def failed(self, reason_code: str) -> None:
            self.failures.append(reason_code)

    consumer = _CommitLostConsumer([_Message(_raw_trade())])
    processor = _Processor()
    health = _Health()

    ReferenceTickKafkaRuntime(
        consumer=consumer,
        processor=processor,  # type: ignore[arg-type]
        health=health,
    ).run()

    assert len(processor.events) == 1
    assert health.failures == ["kafka_commit_uncertain"]
    assert consumer.closed is True


def test_kafka_runtime_does_not_commit_transient_clickhouse_failure() -> None:
    consumer = _Consumer([_Message(_raw_trade())])

    with pytest.raises(RuntimeError, match="clickhouse unavailable"):
        ReferenceTickKafkaRuntime(
            consumer=consumer,
            processor=_Processor(RuntimeError("clickhouse unavailable")),  # type: ignore[arg-type]
        ).run()

    assert consumer.commits == []
    assert consumer.closed is True


def test_kafka_runtime_recovers_without_duplicate_tick_or_offset_commit() -> None:
    consumer = _Consumer([_Message(_raw_trade())])
    store = _RecoveringStore(failures=2)
    metrics = _RecoveryMetrics()

    ReferenceTickKafkaRuntime(
        consumer=consumer,
        processor=ReferenceTickProcessor(store),
        backoff=BoundedExponentialBackoff(
            base_seconds=0.01,
            maximum_seconds=0.04,
        ),
        metrics=metrics,
        random_value=lambda: 0.5,
    ).run()

    assert store.calls == 3
    assert tuple(store.stored) == (UUID(EVENT_ID),)
    assert len(consumer.commits) == 1
    assert [item["outcome"] for item in metrics.attempts] == [
        "retry",
        "retry",
        "recovered",
    ]
    assert "secret" not in json.dumps(metrics.attempts)


def test_reference_runtime_recovers_ambiguous_reset_with_real_store_adapter(
    monkeypatch,
) -> None:
    requests = 0
    inserted_event_ids: set[str] = set()

    def ambiguous_server(request, _timeout=None, **_kw):
        nonlocal requests
        requests += 1
        body = request.data.decode("utf-8")
        rows = body.split("FORMAT JSONEachRow\n", 1)[1]
        for line in rows.splitlines():
            if line:
                inserted_event_ids.add(str(json.loads(line)["event_id"]))
        if requests == 1:
            raise ConnectionResetError("acknowledgement lost")
        return _Response()

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.clickhouse_reference_ticks.urlopen",
        ambiguous_server,
    )
    store = ClickHouseReferenceTickStore(
        base_url="http://clickhouse:8123",
        database="signal_engine",
        username="writer",
        password="secret",
    )
    consumer = _Consumer([_Message(_raw_trade())])

    ReferenceTickKafkaRuntime(
        consumer=consumer,
        processor=ReferenceTickProcessor(store),
        backoff=BoundedExponentialBackoff(
            base_seconds=0.01,
            maximum_seconds=0.04,
        ),
        random_value=lambda: 0.5,
    ).run()

    assert requests == 2
    assert inserted_event_ids == {EVENT_ID}
    assert len(consumer.commits) == 1


def test_kafka_runtime_gracefully_stops_during_clickhouse_backoff() -> None:
    class _StopOnWait(Event):
        def wait(self, timeout=None):
            del timeout
            self.set()
            return True

    consumer = _Consumer([_Message(_raw_trade())])
    stop = _StopOnWait()

    ReferenceTickKafkaRuntime(
        consumer=consumer,
        processor=_Processor(  # type: ignore[arg-type]
            TransientClickHouseError(
                operation="reference_tick_batch_insert",
                reason_code="connection_unavailable",
            )
        ),
        backoff=BoundedExponentialBackoff(
            base_seconds=0.01,
            maximum_seconds=0.04,
        ),
        random_value=lambda: 0.5,
    ).run(stop_event=stop)

    assert stop.is_set()
    assert consumer.commits == []
    assert consumer.closed is True


def test_reference_consumer_has_independent_group_and_manual_commits(monkeypatch) -> None:
    captured = {}

    class StubConsumer:
        def __init__(self, *args, **kwargs):
            captured["args"] = args
            captured["kwargs"] = kwargs

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.kafka_reference_ticks.KafkaConsumer",
        StubConsumer,
    )

    build_reference_tick_consumer(
        topic="marketdata.raw",
        bootstrap_servers="redpanda:9092",
        group_id="reference-tick-writer-v1",
        auto_offset_reset="latest",
        value_format="json",
    )

    assert captured["kwargs"]["enable_auto_commit"] is False
    assert captured["kwargs"]["group_id"] == "reference-tick-writer-v1"
    assert captured["kwargs"]["fetch_min_bytes"] == 512 * 1024
    assert captured["kwargs"]["fetch_max_wait_ms"] == 2_000
    assert captured["kwargs"]["max_poll_records"] == 10_000
    assert captured["kwargs"]["max_poll_interval_ms"] == 900_000


def test_clickhouse_store_skip_anti_join_uses_fast_insert_and_lru_dedupe(monkeypatch) -> None:
    requests = []

    def fake_urlopen(request, *, timeout):
        del timeout
        requests.append(request)
        return _Response()

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.clickhouse_reference_ticks.urlopen",
        fake_urlopen,
    )
    store = ClickHouseReferenceTickStore(
        base_url="http://clickhouse:8123",
        database="signal_engine",
        username="writer",
        password="secret",
        skip_anti_join=True,
    )
    tick = ReferenceTick(
        instrument_id="SBER_TQBR",
        event_at=datetime.fromisoformat(NOW_TEXT),
        received_at=datetime.fromisoformat(NOW_TEXT),
        event_id=UUID(EVENT_ID),
        source_kind="trade",
        trade_price=Decimal("312.123456789"),
        has_trade=True,
    )

    store.persist_many((tick,))
    assert len(requests) == 1
    body = requests[0].data.decode("utf-8")
    sql, row = body.split("FORMAT JSONEachRow\n", 1)
    assert "LEFT ANTI JOIN" not in sql
    assert "async_insert_busy_timeout_ms = 5000" in sql
    assert json.loads(row)["event_id"] == EVENT_ID

    # Duplicate on subsequent batch is skipped locally without another HTTP call.
    store.persist_many((tick,))
    assert len(requests) == 1


def test_clickhouse_store_skip_anti_join_does_not_cache_failed_insert(monkeypatch) -> None:
    attempts = {"count": 0}

    def flaky_urlopen(request, *, timeout):
        del request, timeout
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise HTTPError(
                "http://clickhouse:8123",
                500,
                "server error",
                hdrs=None,  # type: ignore[arg-type]
                fp=BytesIO(b"boom"),
            )
        return _Response()

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.clickhouse_reference_ticks.urlopen",
        flaky_urlopen,
    )
    store = ClickHouseReferenceTickStore(
        base_url="http://clickhouse:8123",
        database="signal_engine",
        username="writer",
        password="secret",
        skip_anti_join=True,
    )
    tick = ReferenceTick(
        instrument_id="SBER_TQBR",
        event_at=datetime.fromisoformat(NOW_TEXT),
        received_at=datetime.fromisoformat(NOW_TEXT),
        event_id=UUID(EVENT_ID),
        source_kind="trade",
        trade_price=Decimal("312.123456789"),
        has_trade=True,
    )

    with pytest.raises(TransientClickHouseError):
        store.persist_many((tick,))
    assert attempts["count"] == 1

    # Retry succeeds because failed event_id was not added to _seen_event_ids.
    store.persist_many((tick,))
    assert attempts["count"] == 2

    # Third call is now skipped as already seen.
    store.persist_many((tick,))
    assert attempts["count"] == 2


def test_reference_consumer_respects_fetch_wait_env_override(monkeypatch) -> None:
    captured = {}

    class StubConsumer:
        def __init__(self, *args, **kwargs):
            captured["args"] = args
            captured["kwargs"] = kwargs

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.kafka_reference_ticks.KafkaConsumer",
        StubConsumer,
    )
    monkeypatch.setenv("REFERENCE_TICK_FETCH_MAX_WAIT_MS", "4000")

    build_reference_tick_consumer(
        topic="marketdata.raw",
        bootstrap_servers="redpanda:9092",
        group_id="reference-tick-writer-v1",
        auto_offset_reset="latest",
        value_format="json",
    )

    assert captured["kwargs"]["fetch_max_wait_ms"] == 4_000
