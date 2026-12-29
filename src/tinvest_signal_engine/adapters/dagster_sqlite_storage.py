"""Standalone resilient SQLite run and schedule storages for Dagster.

Dagster 1.13.x defines ``SQLITE_BUSY_TIMEOUT_SECONDS = 30`` and applies it to
SQLite event-log storages, but ``SqliteRunStorage`` and ``SqliteScheduleStorage``
still call ``create_engine(..., poolclass=NullPool)`` without a ``timeout``,
falling back to pysqlite's 5-second busy timeout and ``synchronous=FULL``.

This module has zero internal package imports so it can be imported either as
``tinvest_signal_engine.adapters.dagster_sqlite_storage`` or bind-mounted as a
standalone ``dagster_sqlite_storage`` module in Dagster containers.
"""

from __future__ import annotations

import inspect
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, TypeVar

import sqlalchemy as db
from dagster import Field, Float, Int, String, StringSource
from dagster import _check as check
from dagster._config.config_schema import UserConfigSchema
from dagster._core.storage.runs.schema import InstanceInfo, RunStorageSqlMetadata
from dagster._core.storage.runs.sqlite.sqlite_run_storage import SqliteRunStorage
from dagster._core.storage.schedules.schema import ScheduleStorageSqlMetadata
from dagster._core.storage.schedules.sqlite.sqlite_schedule_storage import (
    SqliteScheduleStorage,
)
from dagster._core.storage.sql import (
    check_alembic_revision,
    create_engine,
    get_alembic_config,
    safe_commit,
    stamp_alembic_rev,
)
from dagster._core.storage.sqlite import (
    LAST_KNOWN_STAMPED_SQLITE_ALEMBIC_REVISION,
    create_db_conn_string,
)
from dagster._serdes import ConfigurableClassData
from dagster._utils import mkdir_p
from sqlalchemy import event
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import OperationalError
from sqlalchemy.pool import NullPool
from typing_extensions import Self

if TYPE_CHECKING:
    from dagster._core.storage.dagster_run import DagsterRun
    from dagster._core.storage.schedules.base import InstigatorTick, TickData
    from dagster._daemon.types import DaemonHeartbeat

DEFAULT_BUSY_TIMEOUT_SECONDS = 60.0
DEFAULT_SYNCHRONOUS_MODE = "NORMAL"
DEFAULT_LOCK_RETRY_ATTEMPTS = 3
DEFAULT_LOCK_RETRY_BACKOFF_SECONDS = 0.25

_ALLOWED_SYNCHRONOUS_MODES = frozenset({"NORMAL", "FULL"})
_T = TypeVar("_T")


def _validate_options(
    *,
    busy_timeout_seconds: float,
    synchronous: str,
    lock_retry_attempts: int,
    lock_retry_backoff_seconds: float,
) -> tuple[float, str, int, float]:
    timeout = float(busy_timeout_seconds)
    if timeout <= 0:
        raise ValueError(f"busy_timeout_seconds must be > 0, got {busy_timeout_seconds!r}")
    sync_mode = str(synchronous).strip().upper()
    if sync_mode not in _ALLOWED_SYNCHRONOUS_MODES:
        raise ValueError(
            f"synchronous must be one of {sorted(_ALLOWED_SYNCHRONOUS_MODES)}, got {synchronous!r}"
        )
    attempts = int(lock_retry_attempts)
    if attempts < 1:
        raise ValueError(f"lock_retry_attempts must be >= 1, got {lock_retry_attempts!r}")
    backoff = float(lock_retry_backoff_seconds)
    if backoff < 0:
        raise ValueError(
            f"lock_retry_backoff_seconds must be >= 0, got {lock_retry_backoff_seconds!r}"
        )
    return timeout, sync_mode, attempts, backoff


def _create_sqlite_engine(
    conn_string: str,
    *,
    busy_timeout_seconds: float,
    synchronous: str,
) -> Engine:
    timeout_ms = max(1, int(round(busy_timeout_seconds * 1000)))
    engine = create_engine(
        conn_string,
        poolclass=NullPool,
        connect_args={"timeout": busy_timeout_seconds},
    )

    @event.listens_for(engine, "connect")
    def _configure_connection(dbapi_connection: Any, _connection_record: Any) -> None:
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(f"PRAGMA busy_timeout = {timeout_ms}")
            cursor.execute(f"PRAGMA synchronous = {synchronous}")
        finally:
            cursor.close()

    return engine


def _is_sqlite_lock_error(exc: OperationalError) -> bool:
    message = str(exc).lower()
    return "database is locked" in message or "database is busy" in message


def _retry_on_sqlite_lock(
    operation: Callable[[], _T],
    *,
    attempts: int,
    backoff_seconds: float,
    sleeper: Callable[[float], None] = time.sleep,
) -> _T:
    for attempt in range(attempts):
        try:
            return operation()
        except OperationalError as exc:
            if not _is_sqlite_lock_error(exc) or attempt + 1 >= attempts:
                raise
            if backoff_seconds > 0:
                sleeper(backoff_seconds * (2**attempt))
    raise AssertionError("unreachable")


def _common_config_schema() -> UserConfigSchema:
    return {
        "base_dir": StringSource,
        "busy_timeout_seconds": Field(
            Float,
            is_required=False,
            default_value=DEFAULT_BUSY_TIMEOUT_SECONDS,
        ),
        "synchronous": Field(
            String,
            is_required=False,
            default_value=DEFAULT_SYNCHRONOUS_MODE,
        ),
        "lock_retry_attempts": Field(
            Int,
            is_required=False,
            default_value=DEFAULT_LOCK_RETRY_ATTEMPTS,
        ),
        "lock_retry_backoff_seconds": Field(
            Float,
            is_required=False,
            default_value=DEFAULT_LOCK_RETRY_BACKOFF_SECONDS,
        ),
    }


class ResilientSqliteRunStorage(SqliteRunStorage):
    """SQLite run storage with explicit busy_timeout, WAL NORMAL sync, and lock retries."""

    def __init__(
        self,
        conn_string: str,
        inst_data: ConfigurableClassData | None = None,
        *,
        busy_timeout_seconds: float = DEFAULT_BUSY_TIMEOUT_SECONDS,
        synchronous: str = DEFAULT_SYNCHRONOUS_MODE,
        lock_retry_attempts: int = DEFAULT_LOCK_RETRY_ATTEMPTS,
        lock_retry_backoff_seconds: float = DEFAULT_LOCK_RETRY_BACKOFF_SECONDS,
    ):
        (
            self._busy_timeout_seconds,
            self._synchronous,
            self._lock_retry_attempts,
            self._lock_retry_backoff_seconds,
        ) = _validate_options(
            busy_timeout_seconds=busy_timeout_seconds,
            synchronous=synchronous,
            lock_retry_attempts=lock_retry_attempts,
            lock_retry_backoff_seconds=lock_retry_backoff_seconds,
        )
        super().__init__(conn_string, inst_data=inst_data)

    @classmethod
    def config_type(cls) -> UserConfigSchema:
        return _common_config_schema()

    @classmethod
    def from_config_value(  # type: ignore[override]
        cls,
        inst_data: ConfigurableClassData | None,
        config_value: dict[str, Any],
    ) -> ResilientSqliteRunStorage:
        return cls.from_local(inst_data=inst_data, **config_value)

    @classmethod
    def from_local(
        cls,
        base_dir: str,
        inst_data: ConfigurableClassData | None = None,
        *,
        busy_timeout_seconds: float = DEFAULT_BUSY_TIMEOUT_SECONDS,
        synchronous: str = DEFAULT_SYNCHRONOUS_MODE,
        lock_retry_attempts: int = DEFAULT_LOCK_RETRY_ATTEMPTS,
        lock_retry_backoff_seconds: float = DEFAULT_LOCK_RETRY_BACKOFF_SECONDS,
    ) -> Self:
        check.str_param(base_dir, "base_dir")
        timeout, sync_mode, attempts, backoff = _validate_options(
            busy_timeout_seconds=busy_timeout_seconds,
            synchronous=synchronous,
            lock_retry_attempts=lock_retry_attempts,
            lock_retry_backoff_seconds=lock_retry_backoff_seconds,
        )
        mkdir_p(base_dir)
        conn_string = create_db_conn_string(base_dir, "runs")
        engine = _create_sqlite_engine(
            conn_string,
            busy_timeout_seconds=timeout,
            synchronous=sync_mode,
        )
        alembic_config = get_alembic_config(inspect.getfile(SqliteRunStorage))
        should_mark_indexes = False
        try:
            with engine.connect() as connection:
                db_revision, head_revision = check_alembic_revision(alembic_config, connection)
                table_names = db.inspect(engine).get_table_names()
                if not (db_revision and head_revision):
                    if "runs" in table_names:
                        rev_to_stamp = LAST_KNOWN_STAMPED_SQLITE_ALEMBIC_REVISION
                    else:
                        should_mark_indexes = True
                        rev_to_stamp = "head"
                    RunStorageSqlMetadata.create_all(engine)
                    connection.execute(db.text("PRAGMA journal_mode=WAL;"))
                    stamp_alembic_rev(alembic_config, connection, rev=rev_to_stamp)
                    safe_commit(connection)

                table_names = db.inspect(engine).get_table_names()
                if "instance_info" not in table_names:
                    InstanceInfo.create(engine)
        finally:
            engine.dispose()

        run_storage = cls(
            conn_string,
            inst_data=inst_data,
            busy_timeout_seconds=timeout,
            synchronous=sync_mode,
            lock_retry_attempts=attempts,
            lock_retry_backoff_seconds=backoff,
        )
        if should_mark_indexes:
            run_storage.migrate()
            run_storage.optimize()
        return run_storage

    @contextmanager
    def connect(self) -> Iterator[Connection]:
        engine = _create_sqlite_engine(
            self._conn_string,
            busy_timeout_seconds=self._busy_timeout_seconds,
            synchronous=self._synchronous,
        )
        try:
            with engine.connect() as conn:
                with conn.begin():
                    yield conn
        finally:
            engine.dispose()

    def add_run(self, dagster_run: DagsterRun) -> DagsterRun:
        return _retry_on_sqlite_lock(
            lambda: super(ResilientSqliteRunStorage, self).add_run(dagster_run),
            attempts=self._lock_retry_attempts,
            backoff_seconds=self._lock_retry_backoff_seconds,
        )

    def add_daemon_heartbeat(self, daemon_heartbeat: DaemonHeartbeat) -> None:
        _retry_on_sqlite_lock(
            lambda: super(ResilientSqliteRunStorage, self).add_daemon_heartbeat(daemon_heartbeat),
            attempts=self._lock_retry_attempts,
            backoff_seconds=self._lock_retry_backoff_seconds,
        )


class ResilientSqliteScheduleStorage(SqliteScheduleStorage):
    """SQLite schedule storage with explicit busy_timeout, WAL NORMAL sync, and lock retries."""

    def __init__(
        self,
        conn_string: str,
        inst_data: ConfigurableClassData | None = None,
        *,
        busy_timeout_seconds: float = DEFAULT_BUSY_TIMEOUT_SECONDS,
        synchronous: str = DEFAULT_SYNCHRONOUS_MODE,
        lock_retry_attempts: int = DEFAULT_LOCK_RETRY_ATTEMPTS,
        lock_retry_backoff_seconds: float = DEFAULT_LOCK_RETRY_BACKOFF_SECONDS,
    ):
        (
            self._busy_timeout_seconds,
            self._synchronous,
            self._lock_retry_attempts,
            self._lock_retry_backoff_seconds,
        ) = _validate_options(
            busy_timeout_seconds=busy_timeout_seconds,
            synchronous=synchronous,
            lock_retry_attempts=lock_retry_attempts,
            lock_retry_backoff_seconds=lock_retry_backoff_seconds,
        )
        super().__init__(conn_string, inst_data=inst_data)

    @classmethod
    def config_type(cls) -> UserConfigSchema:
        return _common_config_schema()

    @classmethod
    def from_config_value(  # type: ignore[override]
        cls,
        inst_data: ConfigurableClassData | None,
        config_value: dict[str, Any],
    ) -> ResilientSqliteScheduleStorage:
        return cls.from_local(inst_data=inst_data, **config_value)

    @classmethod
    def from_local(
        cls,
        base_dir: str,
        inst_data: ConfigurableClassData | None = None,
        *,
        busy_timeout_seconds: float = DEFAULT_BUSY_TIMEOUT_SECONDS,
        synchronous: str = DEFAULT_SYNCHRONOUS_MODE,
        lock_retry_attempts: int = DEFAULT_LOCK_RETRY_ATTEMPTS,
        lock_retry_backoff_seconds: float = DEFAULT_LOCK_RETRY_BACKOFF_SECONDS,
    ) -> Self:
        check.str_param(base_dir, "base_dir")
        timeout, sync_mode, attempts, backoff = _validate_options(
            busy_timeout_seconds=busy_timeout_seconds,
            synchronous=synchronous,
            lock_retry_attempts=lock_retry_attempts,
            lock_retry_backoff_seconds=lock_retry_backoff_seconds,
        )
        mkdir_p(base_dir)
        conn_string = create_db_conn_string(base_dir, "schedules")
        engine = _create_sqlite_engine(
            conn_string,
            busy_timeout_seconds=timeout,
            synchronous=sync_mode,
        )
        alembic_config = get_alembic_config(inspect.getfile(SqliteScheduleStorage))
        should_migrate_data = False
        try:
            with engine.connect() as connection:
                db_revision, head_revision = check_alembic_revision(alembic_config, connection)
                if not (db_revision and head_revision):
                    table_names = db.inspect(engine).get_table_names()
                    if "job_ticks" in table_names:
                        rev_to_stamp = LAST_KNOWN_STAMPED_SQLITE_ALEMBIC_REVISION
                    else:
                        should_migrate_data = True
                        rev_to_stamp = "head"
                    ScheduleStorageSqlMetadata.create_all(engine)
                    connection.execute(db.text("PRAGMA journal_mode=WAL;"))
                    stamp_alembic_rev(alembic_config, connection, rev=rev_to_stamp)
                    safe_commit(connection)
        finally:
            engine.dispose()

        schedule_storage = cls(
            conn_string,
            inst_data=inst_data,
            busy_timeout_seconds=timeout,
            synchronous=sync_mode,
            lock_retry_attempts=attempts,
            lock_retry_backoff_seconds=backoff,
        )
        if should_migrate_data:
            schedule_storage.migrate()
            schedule_storage.optimize()
        return schedule_storage

    @contextmanager
    def connect(self) -> Iterator[Connection]:
        engine = _create_sqlite_engine(
            self._conn_string,
            busy_timeout_seconds=self._busy_timeout_seconds,
            synchronous=self._synchronous,
        )
        try:
            with engine.connect() as conn:
                with conn.begin():
                    yield conn
        finally:
            engine.dispose()

    def create_tick(self, tick_data: TickData) -> InstigatorTick:
        return _retry_on_sqlite_lock(
            lambda: super(ResilientSqliteScheduleStorage, self).create_tick(tick_data),
            attempts=self._lock_retry_attempts,
            backoff_seconds=self._lock_retry_backoff_seconds,
        )

    def update_tick(self, tick: InstigatorTick) -> InstigatorTick:
        return _retry_on_sqlite_lock(
            lambda: super(ResilientSqliteScheduleStorage, self).update_tick(tick),
            attempts=self._lock_retry_attempts,
            backoff_seconds=self._lock_retry_backoff_seconds,
        )
