"""Regression tests for resilient Dagster SQLite run and schedule storages."""

from __future__ import annotations

import sqlite3
import threading
import time
from pathlib import Path
from unittest.mock import patch

import pytest

pytest.importorskip("dagster")

import sqlalchemy as db
from dagster import DagsterInstance
from dagster._core.storage.dagster_run import DagsterRun, DagsterRunStatus
from dagster._core.types.loadable_target_origin import LoadableTargetOrigin
from dagster._core.remote_origin import (
    InProcessCodeLocationOrigin,
    RemoteInstigatorOrigin,
    RemoteRepositoryOrigin,
)
from dagster._core.scheduler.instigation import InstigatorType, TickData, TickStatus
from dagster._core.storage.runs.sqlite.sqlite_run_storage import SqliteRunStorage
from dagster._core.storage.schedules.sqlite.sqlite_schedule_storage import (
    SqliteScheduleStorage,
)
from dagster._daemon.types import DaemonHeartbeat
from sqlalchemy.exc import OperationalError

from tinvest_signal_engine.adapters.dagster_sqlite_storage import (
    DEFAULT_BUSY_TIMEOUT_SECONDS,
    DEFAULT_SYNCHRONOUS_MODE,
    ResilientSqliteRunStorage,
    ResilientSqliteScheduleStorage,
    _retry_on_sqlite_lock,
)


def _make_run(run_id: str = "run-1") -> DagsterRun:
    return DagsterRun(
        job_name="db_hygiene_job",
        run_id=run_id,
        status=DagsterRunStatus.NOT_STARTED,
        tags={"dagster/schedule_name": "db_hygiene"},
    )


def _make_tick_data() -> TickData:
    origin = RemoteInstigatorOrigin(
        repository_origin=RemoteRepositoryOrigin(
            code_location_origin=InProcessCodeLocationOrigin(
                loadable_target_origin=LoadableTargetOrigin(python_file="defs.py"),
            ),
            repository_name="__repository__",
        ),
        instigator_name="db_hygiene",
    )
    return TickData(
        instigator_origin_id=origin.get_id(),
        instigator_name="db_hygiene",
        instigator_type=InstigatorType.SCHEDULE,
        status=TickStatus.STARTED,
        timestamp=time.time(),
        selector_id=origin.get_selector().get_id(),
    )


def test_run_and_schedule_storages_apply_busy_timeout_and_synchronous_pragmas(
    tmp_path: Path,
) -> None:
    run_storage = ResilientSqliteRunStorage.from_local(str(tmp_path / "history"))
    sched_storage = ResilientSqliteScheduleStorage.from_local(str(tmp_path / "schedules"))

    with run_storage.connect() as conn:
        assert conn.execute(db.text("PRAGMA busy_timeout")).scalar_one() == int(
            DEFAULT_BUSY_TIMEOUT_SECONDS * 1000
        )
        assert conn.execute(db.text("PRAGMA synchronous")).scalar_one() == 1
        assert conn.execute(db.text("PRAGMA journal_mode")).scalar_one() == "wal"

    with sched_storage.connect() as conn:
        assert conn.execute(db.text("PRAGMA busy_timeout")).scalar_one() == int(
            DEFAULT_BUSY_TIMEOUT_SECONDS * 1000
        )
        assert conn.execute(db.text("PRAGMA synchronous")).scalar_one() == 1
        assert conn.execute(db.text("PRAGMA journal_mode")).scalar_one() == "wal"

    assert DEFAULT_SYNCHRONOUS_MODE == "NORMAL"


def test_validation_rejects_unsafe_or_invalid_options(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="synchronous"):
        ResilientSqliteRunStorage.from_local(
            str(tmp_path / "h1"),
            synchronous="OFF; DROP TABLE runs",
        )
    with pytest.raises(ValueError, match="busy_timeout_seconds"):
        ResilientSqliteRunStorage.from_local(
            str(tmp_path / "h2"),
            busy_timeout_seconds=0,
        )
    with pytest.raises(ValueError, match="lock_retry_attempts"):
        ResilientSqliteScheduleStorage.from_local(
            str(tmp_path / "s1"),
            lock_retry_attempts=0,
        )
    with pytest.raises(ValueError, match="lock_retry_backoff_seconds"):
        ResilientSqliteScheduleStorage.from_local(
            str(tmp_path / "s2"),
            lock_retry_backoff_seconds=-0.1,
        )


def test_dagster_instance_rehydrates_resilient_storages_from_yaml(tmp_path: Path) -> None:
    history_dir = tmp_path / "history"
    schedules_dir = tmp_path / "schedules"
    (tmp_path / "dagster.yaml").write_text(
        f"""
run_storage:
  module: tinvest_signal_engine.adapters.dagster_sqlite_storage
  class: ResilientSqliteRunStorage
  config:
    base_dir: {history_dir}
    busy_timeout_seconds: 45.0
    synchronous: NORMAL
    lock_retry_attempts: 4
    lock_retry_backoff_seconds: 0.1
schedule_storage:
  module: tinvest_signal_engine.adapters.dagster_sqlite_storage
  class: ResilientSqliteScheduleStorage
  config:
    base_dir: {schedules_dir}
    busy_timeout_seconds: 45.0
    synchronous: FULL
""".strip()
        + "\n",
        encoding="utf-8",
    )

    instance = DagsterInstance.from_config(str(tmp_path))
    try:
        assert isinstance(instance.run_storage, ResilientSqliteRunStorage)
        assert isinstance(instance.schedule_storage, ResilientSqliteScheduleStorage)

        with instance.run_storage.connect() as conn:
            assert conn.execute(db.text("PRAGMA busy_timeout")).scalar_one() == 45000
            assert conn.execute(db.text("PRAGMA synchronous")).scalar_one() == 1
        with instance.schedule_storage.connect() as conn:
            assert conn.execute(db.text("PRAGMA busy_timeout")).scalar_one() == 45000
            assert conn.execute(db.text("PRAGMA synchronous")).scalar_one() == 2

        run = _make_run("rehydrated-run-1")
        instance.run_storage.add_run(run)
        assert instance.run_storage.has_run("rehydrated-run-1")

        instance.run_storage.add_daemon_heartbeat(
            DaemonHeartbeat(timestamp=time.time(), daemon_type="SCHEDULER", daemon_id="d1")
        )
        assert instance.run_storage.get_daemon_heartbeats()["SCHEDULER"].daemon_id == "d1"

        tick = instance.schedule_storage.create_tick(_make_tick_data())
        updated = instance.schedule_storage.update_tick(tick.with_status(TickStatus.SUCCESS))
        assert updated.status is TickStatus.SUCCESS
    finally:
        instance.dispose()


def test_add_run_waits_through_temporary_sqlite_writer_lock(tmp_path: Path) -> None:
    history_dir = tmp_path / "history"
    run_storage = ResilientSqliteRunStorage.from_local(
        str(history_dir),
        busy_timeout_seconds=10.0,
    )
    db_path = history_dir / "runs.db"
    lock_acquired = threading.Event()
    release_lock = threading.Event()

    def hold_writer_lock() -> None:
        con = sqlite3.connect(str(db_path), isolation_level=None)
        try:
            con.execute("BEGIN IMMEDIATE")
            lock_acquired.set()
            release_lock.wait(timeout=5.0)
            con.execute("COMMIT")
        finally:
            con.close()

    holder = threading.Thread(target=hold_writer_lock)
    holder.start()
    try:
        assert lock_acquired.wait(timeout=2.0)

        def release_soon() -> None:
            time.sleep(0.5)
            release_lock.set()

        releaser = threading.Thread(target=release_soon)
        releaser.start()
        try:
            start = time.monotonic()
            run_storage.add_run(_make_run("contended-run-1"))
            elapsed = time.monotonic() - start
        finally:
            releaser.join(timeout=2.0)
    finally:
        release_lock.set()
        holder.join(timeout=2.0)

    assert elapsed >= 0.4
    assert run_storage.has_run("contended-run-1")


def test_retry_on_sqlite_lock_retries_only_lock_errors(tmp_path: Path) -> None:
    sleeps: list[float] = []
    calls = 0

    def flaky_locked() -> str:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise OperationalError(
                "INSERT INTO runs ...",
                {},
                sqlite3.OperationalError("database is locked"),
            )
        return "ok"

    assert (
        _retry_on_sqlite_lock(
            flaky_locked,
            attempts=3,
            backoff_seconds=0.2,
            sleeper=sleeps.append,
        )
        == "ok"
    )
    assert calls == 3
    assert sleeps == [0.2, 0.4]

    non_lock_calls = 0

    def non_lock_error() -> None:
        nonlocal non_lock_calls
        non_lock_calls += 1
        raise OperationalError(
            "SELECT ...",
            {},
            sqlite3.OperationalError("no such table: runs"),
        )

    with pytest.raises(OperationalError, match="no such table"):
        _retry_on_sqlite_lock(non_lock_error, attempts=3, backoff_seconds=0.2, sleeper=sleeps.append)
    assert non_lock_calls == 1

    run_storage = ResilientSqliteRunStorage.from_local(
        str(tmp_path / "history"),
        lock_retry_attempts=3,
        lock_retry_backoff_seconds=0.0,
    )
    with patch.object(
        SqliteRunStorage,
        "add_run",
        side_effect=OperationalError(
            "INSERT INTO runs ...",
            {},
            sqlite3.OperationalError("database is locked"),
        ),
    ) as mock_add:
        with pytest.raises(OperationalError, match="database is locked"):
            run_storage.add_run(_make_run("fail-after-retries"))
    assert mock_add.call_count == 3

    sched_storage = ResilientSqliteScheduleStorage.from_local(
        str(tmp_path / "schedules"),
        lock_retry_attempts=2,
        lock_retry_backoff_seconds=0.0,
    )
    with patch.object(
        SqliteScheduleStorage,
        "create_tick",
        side_effect=OperationalError(
            "INSERT INTO job_ticks ...",
            {},
            sqlite3.OperationalError("database is busy"),
        ),
    ) as mock_tick:
        with pytest.raises(OperationalError, match="database is busy"):
            sched_storage.create_tick(_make_tick_data())
    assert mock_tick.call_count == 2
