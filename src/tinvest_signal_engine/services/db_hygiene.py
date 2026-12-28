"""Composition root for scheduled PostgreSQL hygiene."""

from __future__ import annotations

import logging
import os
import time

from psycopg import connect

from tinvest_signal_engine.adapters.postgres_hygiene import PostgresDbHygieneStore
from tinvest_signal_engine.application.db_hygiene import DbHygieneUseCase
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.domain.db_hygiene import DbHygienePolicy, DbHygieneReport

logger = logging.getLogger(__name__)


def run_once(*, policy: DbHygienePolicy | None = None) -> DbHygieneReport:
    settings = RuntimeSettings.from_env(service_name="observation_worker")
    effective_policy = policy or DbHygienePolicy(
        observation_retention_hours=int(os.getenv("DB_HYGIENE_OBSERVATION_RETENTION_HOURS") or "25"),
        processed_event_retention_hours=int(os.getenv("DB_HYGIENE_PROCESSED_EVENT_RETENTION_HOURS") or "48"),
        delivery_retention_days=int(os.getenv("DB_HYGIENE_DELIVERY_RETENTION_DAYS") or "14"),
        batch_size=int(os.getenv("DB_HYGIENE_BATCH_SIZE") or "10000"),
        max_batches_per_table=int(os.getenv("DB_HYGIENE_MAX_BATCHES") or "200"),
        batch_pause_seconds=float(os.getenv("DB_HYGIENE_BATCH_PAUSE_SECONDS") or "0.05"),
        max_purge_seconds=float(os.getenv("DB_HYGIENE_MAX_PURGE_SECONDS") or "330"),
    )
    connection = connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_database,
        user=settings.postgres_username,
        password=settings.postgres_password,
        autocommit=True,
        options="-c statement_timeout=60000 -c lock_timeout=5000",
    )
    try:
        use_case = DbHygieneUseCase(
            store=PostgresDbHygieneStore(connection),
            policy=effective_policy,
            sleeper=time.sleep,
            monotonic=time.monotonic,
        )
        report = use_case.run()
        logger.info(
            "DB hygiene completed observations=%s processed_events=%s deliveries=%s "
            "budget_exhausted=%s vacuumed=%s",
            report.purged_observations,
            report.purged_processed_events,
            report.purged_deliveries,
            report.budget_exhausted,
            ",".join(report.vacuumed_tables),
        )
        return report
    finally:
        connection.close()
