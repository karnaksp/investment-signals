"""Daily reports are atomic/idempotent without contaminating detector state."""

import os
import uuid
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path

import psycopg
import pytest

from tinvest_signal_engine.adapters.asset_position_publisher import (
    PostgresAssetPositionPublisher,
)
from tinvest_signal_engine.adapters.daily_positions_report import (
    PostgresDailyPositionPublisher,
)
from tinvest_signal_engine.adapters.postgres_reliability import (
    PostgresReliableProcessingStore,
)
from tinvest_signal_engine.application.reliable_processing import (
    BrokerEvent,
    DetectionBatch,
)
from tinvest_signal_engine.domain.asset_positions import (
    AssetPositionGroup,
    AssetPositionReport,
    AssetPositionSection,
)
from tinvest_signal_engine.domain.commodity_positions import PositionContext
from tinvest_signal_engine.domain.daily_positions import (
    DailyPositionComparison,
    PositionSnapshot,
    PositionTotal,
)
from tinvest_signal_engine.domain.reliable_processing import (
    DeliveryTarget,
    EventReplayConflict,
)

pytestmark = pytest.mark.integration


@pytest.mark.skipif(os.getenv("RUN_INTEGRATION", "").lower() not in {"1", "true", "yes"},
                    reason="Set RUN_INTEGRATION=1 and stack up")
@pytest.mark.parametrize("mode", ["legacy", "digest", "asset", "ruble", "session"])
def test_daily_report_replay_keeps_one_outbox_and_no_detector_checkpoint(mode):
    connection = psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("HOST_POSTGRES_PORT", "35432")),
        dbname=os.getenv("POSTGRES_DATABASE", "signal_engine"),
        user=os.getenv("POSTGRES_USERNAME", "signal_engine"),
        password=os.getenv("POSTGRES_PASSWORD", "signal_engine"), autocommit=True,
    )
    schema = "itest_daily_" + uuid.uuid4().hex
    try:
        with connection.cursor() as cursor:
            cursor.execute(f'CREATE SCHEMA "{schema}"')
            cursor.execute(f'SET search_path TO "{schema}"')
            root = Path(__file__).resolve().parents[2]
            for migration in sorted((root / "sql/postgres/migrations").glob("*.up.sql")):
                cursor.execute(migration.read_text())
        store = PostgresReliableProcessingStore(connection, signal_table="market_signals")
        previous = PositionSnapshot(
            date(2026, 10, 29), datetime(2026, 10, 29, 8, tzinfo=UTC),
            tuple(row for p in ("au", "ag") for row in (
                PositionTotal(p, "broker_clients", 100, 40, 0, 0),
                PositionTotal(p, "direct_members", 20, 80, 0, 0),
            )), "https://www.shfe.com.cn/previous", "a" * 64,
        )
        current = PositionSnapshot(
            date(2026, 10, 30), datetime(2026, 10, 30, 8, tzinfo=UTC),
            tuple(row for p in ("au", "ag") for row in (
                PositionTotal(p, "broker_clients", 110, 40, 10, 0),
                PositionTotal(p, "direct_members", 20, 90, 0, 10),
            )), "https://www.shfe.com.cn/current", "b" * 64,
        )
        comparison = DailyPositionComparison(current, previous)
        publisher_type = PostgresAssetPositionPublisher if mode in {"asset", "ruble"} else PostgresDailyPositionPublisher
        publisher = publisher_type(store=store, target=DeliveryTarget("telegram", "test"))
        context = None if mode == "legacy" else PositionContext()
        if mode == "session":
            from datetime import timedelta

            from tinvest_signal_engine.adapters.session_open_publisher import (
                PostgresSessionBoundaryPublisher,
            )
            from tinvest_signal_engine.domain.session_open import SessionBoundary

            opening = SessionBoundary("china_stocks", "Китай", "Акции",
                                     datetime(2026, 11, 5, 1, 30, tzinfo=UTC),
                                     "Asia/Shanghai", "https://english.sse.com.cn/start/trading/schedule/")
            session_publisher = PostgresSessionBoundaryPublisher(store=store, target=DeliveryTarget("telegram", "test"),
                                                            display_timezone="Europe/Istanbul")
            assert session_publisher.publish((opening,), generated_at=opening.event_at)
            # Recreate the producer to simulate a restart within the same minute.
            restarted = PostgresSessionBoundaryPublisher(store=store, target=DeliveryTarget("telegram", "test"),
                                                     display_timezone="Europe/Istanbul")
            assert not restarted.publish((opening,), generated_at=opening.event_at + timedelta(seconds=20))
            assert not restarted.publish((opening,), generated_at=opening.event_at + timedelta(minutes=1))
            # A close has an independent identity even for the same market and minute.
            closing = replace(opening, event_kind="close")
            hong_kong = replace(closing, session_id="hong_kong", title="Гонконг")
            assert session_publisher.publish((closing, hong_kong), generated_at=closing.event_at)
            assert not restarted.publish((hong_kong, closing), generated_at=closing.event_at + timedelta(seconds=20))
        elif mode == "ruble":
            section = AssetPositionSection(
                "MOEX", "Si", "daily", current.trading_day, previous.trading_day, current.published_at,
                (AssetPositionGroup("individuals", 110, 40, 100, 40), AssetPositionGroup("legal_entities", 20, 90, 20, 80)),
                "https://www.moex.com", "b" * 64, open_interest=130, previous_open_interest=120,
                comparison_method="exchange_reported_daily_change", reported_gross_open_positions=260,
                previous_reported_gross_open_positions=240,
            )
            report = AssetPositionReport("usd_rub", (section,))
            assert publisher.publish_reports((report,), generated_at=datetime.now(UTC))
            assert not publisher.publish_reports((replace(report, sections=(replace(section, source_sha256="c"*64),)),),
                                                  generated_at=datetime.now(UTC))
            revised = replace(section, groups=(replace(section.groups[0], longs=111), replace(section.groups[1], longs=19)))
            with pytest.raises(EventReplayConflict):
                publisher.publish_reports((replace(report, sections=(revised,)),), generated_at=datetime.now(UTC))
        else:
            assert publisher.publish(comparison, generated_at=datetime.now(UTC), context=context)
            assert not publisher.publish(comparison, generated_at=datetime.now(UTC),
                                         context=PositionContext((), ("ICE",)) if mode != "legacy" else None)
            with pytest.raises(EventReplayConflict):
                publisher.publish(DailyPositionComparison(replace(current, source_sha256="c" * 64), previous),
                                  generated_at=datetime.now(UTC), context=context)
        # Tick processing must still require its state checkpoint and roll back
        # its inbox insert when no checkpoint is provided.
        tick = BrokerEvent("missing-checkpoint", "trade", "marketdata.raw", 0, 1, b"x" * 32, {})
        with pytest.raises(ValueError, match="state checkpoint"):
            store.persist_detection_once(tick, DetectionBatch())
        with connection.cursor() as cursor:
            reports = 2 if mode in {"asset", "session"} else 1
            for query, count in (
                ("SELECT count(*) FROM processed_events", reports),
                ("SELECT count(*) FROM market_signals", reports),
                ("SELECT count(*) FROM delivery_outbox", reports),
                ("SELECT count(*) FROM detector_state_snapshots", 0),
            ):
                cursor.execute(query)
                assert cursor.fetchone()[0] == count
    finally:
        with connection.cursor() as cursor:
            cursor.execute("SET search_path TO public")
            cursor.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        connection.close()
