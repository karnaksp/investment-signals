"""PostgreSQL adapter for safe ordered database hygiene."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.application.db_hygiene import DbHygieneStorePort

if TYPE_CHECKING:
    from datetime import datetime


def _safe_identifier(value: str) -> str:
    candidate = value.strip()
    if not re.fullmatch(r"[a-z_][a-z0-9_]*", candidate):
        raise ValueError(f"Unsafe SQL identifier: {value!r}")
    return candidate


class PostgresDbHygieneStore(DbHygieneStorePort):
    """Runs FK-safe batched deletes and non-blocking VACUUM (ANALYZE)."""

    def __init__(self, connection: Any) -> None:
        self._connection = connection

    def purge_published_observations(self, *, before: datetime, limit: int) -> int:
        with self._connection.cursor() as cursor:
            cursor.execute(
                """
                WITH purgeable AS MATERIALIZED (
                    SELECT observation_id
                    FROM detector_observation_outbox
                    WHERE status = 'published'
                      AND published_at < %s
                      AND published_at < now() - INTERVAL '24 hours'
                    ORDER BY published_at, observation_id
                    LIMIT %s
                )
                DELETE FROM detector_observation_outbox AS target
                USING purgeable
                WHERE target.observation_id = purgeable.observation_id
                """,
                (before, limit),
            )
            return int(cursor.rowcount)

    def purge_unreferenced_processed_events(self, *, before: datetime, limit: int) -> int:
        with self._connection.cursor() as cursor:
            cursor.execute(
                """
                WITH purgeable AS MATERIALIZED (
                    SELECT inbox.ctid
                    FROM processed_events AS inbox
                    WHERE inbox.processed_at < %s
                      AND NOT (
                          inbox.event_id = ANY(
                              ARRAY(
                                  SELECT source_event_id
                                  FROM detector_state_snapshots
                                  WHERE source_event_id IS NOT NULL
                              )
                          )
                      )
                      AND NOT EXISTS (
                          SELECT 1
                          FROM detector_observation_outbox AS outbox
                          WHERE outbox.source_event_id = inbox.event_id
                      )
                    ORDER BY inbox.processed_at
                    LIMIT %s
                )
                DELETE FROM processed_events AS target
                USING purgeable
                WHERE target.ctid = purgeable.ctid
                """,
                (before, limit),
            )
            return int(cursor.rowcount)

    def purge_delivered_outbox(self, *, before: datetime, limit: int) -> int:
        with self._connection.cursor() as cursor:
            cursor.execute(
                """
                WITH purgeable AS MATERIALIZED (
                    SELECT outbox_id
                    FROM delivery_outbox
                    WHERE status = 'delivered'
                      AND delivered_at IS NOT NULL
                      AND delivered_at < %s
                    ORDER BY delivered_at, outbox_id
                    LIMIT %s
                )
                DELETE FROM delivery_outbox AS target
                USING purgeable
                WHERE target.outbox_id = purgeable.outbox_id
                """,
                (before, limit),
            )
            return int(cursor.rowcount)

    def vacuum_analyze(self, tables: tuple[str, ...]) -> tuple[str, ...]:
        done: list[str] = []
        with self._connection.cursor() as cursor:
            cursor.execute("SET statement_timeout = 180000")
            try:
                for raw_name in tables:
                    table = _safe_identifier(raw_name)
                    cursor.execute(
                        "SELECT to_regclass(%s)",
                        (f"public.{table}",),
                    )
                    exists_row = cursor.fetchone()
                    if not exists_row or exists_row[0] is None:
                        continue
                    cursor.execute(f"VACUUM (ANALYZE) public.{table}")
                    done.append(table)
            finally:
                cursor.execute("RESET statement_timeout")
        return tuple(done)

    def fetch_table_sizes_bytes(self, tables: tuple[str, ...]) -> dict[str, int]:
        sizes: dict[str, int] = {}
        with self._connection.cursor() as cursor:
            for raw_name in tables:
                table = _safe_identifier(raw_name)
                cursor.execute(
                    """
                    SELECT pg_total_relation_size(c.oid)
                    FROM pg_class c
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'public' AND c.relname = %s
                    """,
                    (table,),
                )
                row = cursor.fetchone()
                if row is not None and row[0] is not None:
                    sizes[table] = int(row[0])
        return sizes
