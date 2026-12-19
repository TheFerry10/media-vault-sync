from __future__ import annotations

import os
import sqlite3
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from types import TracebackType
from typing import Self

from .domain import (
    CaptureTimeSource,
    LedgerItem,
    Source,
    Status,
)
from .domain import FailureKind as PipelineFailureKind
from .scheduler import FailureKind as IntakeFailureKind
from .scheduler import Snapshot

_ITEM_COLUMNS = (
    "id",
    "source_id",
    "source_path",
    "destination",
    "staged_path",
    "pending_path",
    "status",
    "error",
    "failure_kind",
    "attempt_count",
    "next_retry_at",
    "content_hash",
    "capture_time",
    "capture_time_source",
    "attempt_started_at",
    "state_changed_at",
)


class LedgerUnavailableError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class ProgressTransition:
    state: str
    changed_at: str
    failure_kind: str | None
    next_retry_at: str | None


@dataclass(frozen=True, slots=True)
class ProgressAttempt:
    id: str
    source_id: str
    source_path: str
    destination: str | None
    state: str
    failure_kind: str | None
    attempt_count: int
    next_retry_at: str | None
    started_at: str | None
    changed_at: str | None
    transitions: tuple[ProgressTransition, ...]


@dataclass(frozen=True, slots=True)
class IntakeObservation:
    source_id: str
    path: str
    stable_runs: int
    failure_kind: str | None
    observed_at: str | None


@dataclass(frozen=True, slots=True)
class ProgressSnapshot:
    attempts: tuple[ProgressAttempt, ...]
    observations: tuple[IntakeObservation, ...]


@dataclass(frozen=True, slots=True)
class PollRun:
    id: str
    started_at: str
    finished_at: str | None
    seen: int
    waiting: int
    published: int
    failed: int
    outcome: str
    diagnostic: str


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class Ledger:
    def __init__(self, path: Path, *, clock: Callable[[], datetime] = _utc_now) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path)
        self.clock = clock

    def __enter__(self) -> Self:
        self.db.__enter__()
        try:
            self.db.execute(
                "CREATE TABLE IF NOT EXISTS items (id TEXT PRIMARY KEY, source_id TEXT, "
                "source_path TEXT NOT NULL DEFAULT '', destination TEXT, staged_path TEXT, "
                "pending_path TEXT, status TEXT, error TEXT, failure_kind TEXT, "
                "attempt_count INTEGER NOT NULL DEFAULT 0, next_retry_at TEXT, "
                "content_hash BLOB, capture_time TEXT, capture_time_source TEXT, "
                "attempt_started_at TEXT, state_changed_at TEXT)"
            )
            self.db.execute(
                "CREATE TABLE IF NOT EXISTS item_transitions ("
                "run_id TEXT NOT NULL, status TEXT NOT NULL, changed_at TEXT NOT NULL, "
                "error TEXT, failure_kind TEXT, next_retry_at TEXT)"
            )
            self.db.execute(
                "CREATE TABLE IF NOT EXISTS intake ("
                "source_id TEXT NOT NULL, path TEXT NOT NULL, size INTEGER NOT NULL, "
                "mtime_ns INTEGER NOT NULL, stable_runs INTEGER NOT NULL, "
                "failure_kind TEXT, failure_since REAL, notified INTEGER NOT NULL DEFAULT 0, "
                "observed_at TEXT, "
                "PRIMARY KEY (source_id, path))"
            )
            self.db.execute(
                "CREATE TABLE IF NOT EXISTS poll_runs ("
                "id TEXT PRIMARY KEY, started_at TEXT NOT NULL, "
                "finished_at TEXT, seen INTEGER NOT NULL DEFAULT 0, "
                "waiting INTEGER NOT NULL DEFAULT 0, "
                "published INTEGER NOT NULL DEFAULT 0, "
                "failed INTEGER NOT NULL DEFAULT 0, "
                "outcome TEXT NOT NULL, diagnostic TEXT NOT NULL)"
            )
            columns = {
                row[1] for row in self.db.execute("PRAGMA table_info(items)").fetchall()
            }
            migrations = {
                "source_path": "TEXT NOT NULL DEFAULT ''",
                "failure_kind": "TEXT",
                "attempt_count": "INTEGER NOT NULL DEFAULT 0",
                "next_retry_at": "TEXT",
                "content_hash": "BLOB",
                "capture_time": "TEXT",
                "capture_time_source": "TEXT",
                "attempt_started_at": "TEXT",
                "state_changed_at": "TEXT",
            }
            for name, declaration in migrations.items():
                if name not in columns:
                    self.db.execute(
                        f"ALTER TABLE items ADD COLUMN {name} {declaration}"
                    )
            intake_columns = {
                row[1]
                for row in self.db.execute("PRAGMA table_info(intake)").fetchall()
            }
            if "observed_at" not in intake_columns:
                self.db.execute("ALTER TABLE intake ADD COLUMN observed_at TEXT")
        except sqlite3.Error:
            self.db.close()
            raise
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        try:
            self.db.__exit__(exc_type, exc, traceback)
        finally:
            self.db.close()

    def start(
        self,
        run_id: str,
        source: Source,
        source_path: str,
        destination: str,
        staged: Path,
        pending: str,
        capture_time: datetime,
        capture_time_source: CaptureTimeSource,
        attempt_count: int,
    ) -> None:
        changed_at = self.clock().astimezone(timezone.utc).isoformat()
        self.db.execute(
            "INSERT INTO items "
            "(id, source_id, source_path, destination, staged_path, pending_path, "
            "status, error, failure_kind, attempt_count, next_retry_at, content_hash, "
            "capture_time, capture_time_source, attempt_started_at, state_changed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?, NULL, NULL, ?, ?, ?, ?)",
            (
                run_id,
                source.id,
                source_path,
                destination,
                str(staged),
                pending,
                Status.STAGING,
                attempt_count,
                capture_time.isoformat(),
                capture_time_source,
                changed_at,
                changed_at,
            ),
        )
        self._record_transition(run_id, Status.STAGING, changed_at, None, None, None)
        self.db.commit()

    def record_hash(self, run_id: str, content_hash: bytes) -> None:
        self.db.execute(
            "UPDATE items SET content_hash = ? WHERE id = ?",
            (content_hash, run_id),
        )
        self.db.commit()

    def update(
        self,
        run_id: str,
        status: Status,
        error: str | None = None,
        failure_kind: PipelineFailureKind | None = None,
        attempt_count: int = 0,
        next_retry_at: str | None = None,
    ) -> None:
        changed_at = self.clock().astimezone(timezone.utc).isoformat()
        self.db.execute(
            "UPDATE items SET status = ?, error = ?, failure_kind = ?, "
            "attempt_count = ?, next_retry_at = ?, state_changed_at = ? WHERE id = ?",
            (
                status,
                error,
                failure_kind,
                attempt_count,
                next_retry_at,
                changed_at,
                run_id,
            ),
        )
        self._record_transition(
            run_id, status, changed_at, error, failure_kind, next_retry_at
        )
        self.db.commit()

    def record_transition(
        self,
        run_id: str,
        status: Status,
        error: str | None = None,
        failure_kind: PipelineFailureKind | None = None,
        next_retry_at: str | None = None,
    ) -> None:
        changed_at = self.clock().astimezone(timezone.utc).isoformat()
        self._record_transition(
            run_id, status, changed_at, error, failure_kind, next_retry_at
        )
        self.db.commit()

    def start_poll_run(self, run_id: str, started_at: datetime) -> None:
        self.db.execute(
            "INSERT INTO poll_runs "
            "(id, started_at, finished_at, seen, waiting, published, failed, "
            "outcome, diagnostic) VALUES (?, ?, NULL, 0, 0, 0, 0, ?, ?)",
            (
                run_id,
                started_at.astimezone(timezone.utc).isoformat(),
                "running",
                "in_progress",
            ),
        )
        self.db.commit()

    def finish_poll_run(
        self,
        run_id: str,
        finished_at: datetime,
        *,
        seen: int,
        waiting: int,
        published: int,
        failed: int,
        outcome: str,
        diagnostic: str,
    ) -> None:
        self.db.execute(
            "UPDATE poll_runs SET finished_at = ?, seen = ?, waiting = ?, "
            "published = ?, failed = ?, outcome = ?, diagnostic = ? WHERE id = ?",
            (
                finished_at.astimezone(timezone.utc).isoformat(),
                seen,
                waiting,
                published,
                failed,
                outcome,
                diagnostic,
                run_id,
            ),
        )
        self.db.commit()

    def observe(self, source_id: str, path: str, snapshot: Snapshot) -> bool:
        observed_at = self.clock().astimezone(timezone.utc).isoformat()
        row = self.db.execute(
            "SELECT size, mtime_ns, stable_runs FROM intake "
            "WHERE source_id = ? AND path = ?",
            (source_id, path),
        ).fetchone()
        if row is not None and (row[0], row[1]) == (snapshot.size, snapshot.mtime_ns):
            stable_runs = int(row[2]) + 1
            self.db.execute(
                "UPDATE intake SET stable_runs = ?, observed_at = ? "
                "WHERE source_id = ? AND path = ?",
                (stable_runs, observed_at, source_id, path),
            )
        else:
            stable_runs = 1
            self.db.execute(
                "INSERT INTO intake "
                "(source_id, path, size, mtime_ns, stable_runs, failure_kind, "
                "failure_since, notified, observed_at) "
                "VALUES (?, ?, ?, ?, 1, NULL, NULL, 0, ?) "
                "ON CONFLICT(source_id, path) DO UPDATE SET size = excluded.size, "
                "mtime_ns = excluded.mtime_ns, stable_runs = 1, failure_kind = NULL, "
                "failure_since = NULL, notified = 0, observed_at = excluded.observed_at",
                (
                    source_id,
                    path,
                    snapshot.size,
                    snapshot.mtime_ns,
                    observed_at,
                ),
            )
        self.db.commit()
        return stable_runs >= 2

    def _record_transition(
        self,
        run_id: str,
        status: Status,
        changed_at: str,
        error: str | None,
        failure_kind: PipelineFailureKind | None,
        next_retry_at: str | None,
    ) -> None:
        self.db.execute(
            "INSERT INTO item_transitions "
            "(run_id, status, changed_at, error, failure_kind, next_retry_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (run_id, status, changed_at, error, failure_kind, next_retry_at),
        )

    def paths_for_source(self, source_id: str) -> set[str]:
        rows = self.db.execute(
            "SELECT path FROM intake WHERE source_id = ?", (source_id,)
        ).fetchall()
        return {row[0] for row in rows}

    def failure_kind(self, source_id: str, path: str) -> IntakeFailureKind | None:
        row = self.db.execute(
            "SELECT failure_kind FROM intake WHERE source_id = ? AND path = ?",
            (source_id, path),
        ).fetchone()
        return (
            IntakeFailureKind(row[0])
            if row is not None and row[0] is not None
            else None
        )

    def reset_stability(self, source_id: str, path: str) -> None:
        self.db.execute(
            "UPDATE intake SET stable_runs = 0 WHERE source_id = ? AND path = ?",
            (source_id, path),
        )
        self.db.commit()

    def reset_stability_for_source(self, source_id: str) -> None:
        self.db.execute(
            "UPDATE intake SET stable_runs = 0 WHERE source_id = ?", (source_id,)
        )
        self.db.commit()

    def forget(self, source_id: str, path: str) -> None:
        self.db.execute(
            "DELETE FROM intake WHERE source_id = ? AND path = ?", (source_id, path)
        )
        self.db.commit()

    def record_failure(
        self, source_id: str, path: str, kind: IntakeFailureKind, now: float
    ) -> tuple[float, bool]:
        row = self.db.execute(
            "SELECT failure_kind, failure_since, notified FROM intake "
            "WHERE source_id = ? AND path = ?",
            (source_id, path),
        ).fetchone()
        if row is not None and row[0] == kind.value and row[1] is not None:
            failure_since, notified = row[1], bool(row[2])
        else:
            failure_since, notified = now, False
        self.db.execute(
            "UPDATE intake SET failure_kind = ?, failure_since = ?, notified = ? "
            "WHERE source_id = ? AND path = ?",
            (kind.value, failure_since, int(notified), source_id, path),
        )
        self.db.commit()
        return failure_since, notified

    def mark_notified(self, source_id: str, path: str) -> None:
        self.db.execute(
            "UPDATE intake SET notified = 1 WHERE source_id = ? AND path = ?",
            (source_id, path),
        )
        self.db.commit()

    def recoverable_items(self) -> list[LedgerItem]:
        rows = self.db.execute(
            f"SELECT {', '.join(_ITEM_COLUMNS)} FROM items ORDER BY rowid"
        ).fetchall()
        return [_ledger_item(row) for row in rows]

    def set_destination(self, run_id: str, destination: str) -> None:
        self.db.execute(
            "UPDATE items SET destination = ? WHERE id = ?", (destination, run_id)
        )
        self.db.commit()

    def find_published(self, source_id: str, content_hash: bytes) -> str | None:
        row = self.db.execute(
            "SELECT destination FROM items "
            "WHERE source_id = ? AND content_hash IN (?, ?) AND status = ? "
            "ORDER BY rowid LIMIT 1",
            (source_id, content_hash, content_hash.hex(), Status.PUBLISHED),
        ).fetchone()
        return None if row is None else str(row[0])

    def latest(self, source_id: str, source_path: str) -> LedgerItem | None:
        row = self.db.execute(
            f"SELECT {', '.join(_ITEM_COLUMNS)} FROM items "
            "WHERE source_id = ? AND source_path = ? ORDER BY rowid DESC LIMIT 1",
            (source_id, source_path),
        ).fetchone()
        return _ledger_item(row) if row is not None else None


def list_items(path: Path) -> list[LedgerItem]:
    db = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    try:
        columns = {row[1] for row in db.execute("PRAGMA table_info(items)")}

        def expression(name: str) -> str:
            if name in columns:
                return name
            return {
                "id": "''",
                "source_id": "''",
                "source_path": "''",
                "destination": "''",
                "staged_path": "''",
                "pending_path": "''",
                "status": "'failed'",
                "attempt_count": "0",
                "content_hash": "NULL",
            }.get(name, "NULL")

        rows = db.execute(
            f"SELECT {', '.join(expression(name) for name in _ITEM_COLUMNS)} "
            "FROM items ORDER BY rowid"
        ).fetchall()
    finally:
        db.close()
    return [_ledger_item(row) for row in rows]


def list_failed_items(path: Path) -> list[LedgerItem]:
    latest: dict[tuple[str, str], LedgerItem] = {}
    for item in list_items(path):
        source_path = item.source_path or item.destination
        latest[(item.source_id, source_path)] = item
    return [item for item in latest.values() if item.status == Status.FAILED]


def aggregate_status_counts(path: Path) -> dict[str, dict[str, int]]:
    try:
        uri = f"{path.resolve().as_uri()}?mode=ro&immutable=1"
        with sqlite3.connect(uri, uri=True) as connection:
            rows = connection.execute(
                "SELECT source_id, status, COUNT(*) FROM items "
                "GROUP BY source_id, status"
            ).fetchall()
    except (OSError, sqlite3.Error) as exc:
        raise LedgerUnavailableError("Ledger status is unavailable.") from exc

    counts: dict[str, dict[str, int]] = {}
    for source_id, status, count in rows:
        source_counts = counts.setdefault(str(source_id), {})
        source_counts[str(status)] = int(count)
    return counts


def list_poll_runs(path: Path, limit: int = 50) -> list[PollRun]:
    try:
        uri = f"{path.resolve().as_uri()}?mode=ro"
        with sqlite3.connect(uri, uri=True) as connection:
            columns = {
                row[1] for row in connection.execute("PRAGMA table_info(poll_runs)")
            }
            required = {
                "id",
                "started_at",
                "finished_at",
                "seen",
                "waiting",
                "published",
                "failed",
                "outcome",
                "diagnostic",
            }
            if not required.issubset(columns):
                raise LedgerUnavailableError("Poll history is unavailable.")
            rows = connection.execute(
                "SELECT id, started_at, finished_at, seen, waiting, published, "
                "failed, outcome, diagnostic FROM poll_runs "
                "ORDER BY started_at DESC, rowid DESC LIMIT ?",
                (min(max(limit, 0), 50),),
            ).fetchall()
            return [_poll_run(row) for row in rows]
    except LedgerUnavailableError:
        raise
    except (OSError, sqlite3.Error, TypeError, ValueError) as exc:
        raise LedgerUnavailableError("Poll history is unavailable.") from exc


def latest_completed_poll(path: Path) -> PollRun | None:
    try:
        uri = f"{path.resolve().as_uri()}?mode=ro"
        with sqlite3.connect(uri, uri=True) as connection:
            columns = {
                row[1] for row in connection.execute("PRAGMA table_info(poll_runs)")
            }
            required = {
                "id",
                "started_at",
                "finished_at",
                "seen",
                "waiting",
                "published",
                "failed",
                "outcome",
                "diagnostic",
            }
            if not required.issubset(columns):
                raise LedgerUnavailableError("Poll history is unavailable.")
            row = connection.execute(
                "SELECT id, started_at, finished_at, seen, waiting, published, "
                "failed, outcome, diagnostic FROM poll_runs "
                "WHERE outcome = 'completed' AND finished_at IS NOT NULL "
                "ORDER BY finished_at DESC, rowid DESC LIMIT 1"
            ).fetchone()
            return _poll_run(row) if row is not None else None
    except LedgerUnavailableError:
        raise
    except (OSError, sqlite3.Error, TypeError, ValueError) as exc:
        raise LedgerUnavailableError("Poll history is unavailable.") from exc


def _poll_run(row: tuple[object, ...]) -> PollRun:
    (
        run_id,
        started_at,
        finished_at,
        seen,
        waiting,
        published,
        failed,
        outcome,
        diagnostic,
    ) = row
    return PollRun(
        str(run_id),
        str(started_at),
        str(finished_at) if finished_at is not None else None,
        int(str(seen)),
        int(str(waiting)),
        int(str(published)),
        int(str(failed)),
        str(outcome),
        str(diagnostic),
    )


def read_progress(path: Path) -> ProgressSnapshot:
    try:
        uri = f"{path.resolve().as_uri()}?mode=ro"
        with sqlite3.connect(uri, uri=True) as connection:
            item_columns = {
                row[1] for row in connection.execute("PRAGMA table_info(items)")
            }
            if not item_columns:
                raise LedgerUnavailableError("Ledger items are unavailable.")

            def item_expression(name: str) -> str:
                return name if name in item_columns else "NULL"

            item_rows = connection.execute(
                "SELECT rowid, id, source_id, "
                f"{item_expression('source_path')}, {item_expression('destination')}, "
                f"{item_expression('status')}, {item_expression('failure_kind')}, "
                f"{item_expression('attempt_count')}, "
                f"{item_expression('next_retry_at')}, "
                f"{item_expression('attempt_started_at')}, "
                f"{item_expression('state_changed_at')} "
                "FROM items ORDER BY rowid"
            ).fetchall()

            transitions: dict[str, list[ProgressTransition]] = {}
            table_names = {
                str(row[0])
                for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                )
            }
            if "item_transitions" in table_names:
                transition_rows = connection.execute(
                    "SELECT run_id, status, changed_at, failure_kind, next_retry_at "
                    "FROM item_transitions ORDER BY rowid"
                ).fetchall()
                for (
                    run_id,
                    state,
                    changed_at,
                    failure_kind,
                    next_retry_at,
                ) in transition_rows:
                    transitions.setdefault(str(run_id), []).append(
                        ProgressTransition(
                            str(state),
                            str(changed_at),
                            str(failure_kind) if failure_kind is not None else None,
                            str(next_retry_at) if next_retry_at is not None else None,
                        )
                    )

            attempts_list: list[ProgressAttempt] = []
            for row in item_rows:
                attempt_transitions = tuple(transitions.get(str(row[1]), ()))
                latest_transition = (
                    attempt_transitions[-1] if attempt_transitions else None
                )
                attempts_list.append(
                    ProgressAttempt(
                        str(row[1]),
                        str(row[2]),
                        str(row[3]) if row[3] is not None else "",
                        str(row[4]) if row[4] is not None else None,
                        latest_transition.state
                        if latest_transition is not None
                        else str(row[5])
                        if row[5] is not None
                        else "unrecognized",
                        latest_transition.failure_kind
                        if latest_transition is not None
                        else str(row[6])
                        if row[6] is not None
                        else None,
                        int(str(row[7])) if row[7] is not None else 0,
                        latest_transition.next_retry_at
                        if latest_transition is not None
                        else str(row[8])
                        if row[8] is not None
                        else None,
                        str(row[9]) if row[9] is not None else None,
                        latest_transition.changed_at
                        if latest_transition is not None
                        else str(row[10])
                        if row[10] is not None
                        else None,
                        attempt_transitions,
                    )
                )
            attempts = tuple(attempts_list)

            observations: tuple[IntakeObservation, ...] = ()
            if "intake" in table_names:
                intake_columns = {
                    row[1] for row in connection.execute("PRAGMA table_info(intake)")
                }
                observed_expression = (
                    "observed_at" if "observed_at" in intake_columns else "NULL"
                )
                failure_expression = (
                    "failure_kind" if "failure_kind" in intake_columns else "NULL"
                )
                observation_rows = connection.execute(
                    "SELECT source_id, path, stable_runs, "
                    f"{failure_expression}, {observed_expression} "
                    "FROM intake ORDER BY rowid"
                ).fetchall()
                observations = tuple(
                    IntakeObservation(
                        str(source_id),
                        str(path),
                        int(str(stable_runs)),
                        str(failure_kind) if failure_kind is not None else None,
                        str(observed_at) if observed_at is not None else None,
                    )
                    for (
                        source_id,
                        path,
                        stable_runs,
                        failure_kind,
                        observed_at,
                    ) in observation_rows
                )
    except LedgerUnavailableError:
        raise
    except (OSError, sqlite3.Error) as exc:
        raise LedgerUnavailableError("Ledger status is unavailable.") from exc
    return ProgressSnapshot(attempts, observations)


def _ledger_item(row: tuple[object, ...]) -> LedgerItem:
    (
        item_id,
        source_id,
        source_path,
        destination,
        staged_path,
        pending_path,
        status,
        error,
        failure_kind,
        attempt_count,
        next_retry_at,
        content_hash,
        capture_time,
        capture_time_source,
        attempt_started_at,
        state_changed_at,
    ) = row
    return LedgerItem(
        str(item_id),
        str(source_id),
        str(source_path),
        str(destination),
        str(staged_path),
        str(pending_path),
        Status(str(status)),
        str(error) if error is not None else None,
        PipelineFailureKind(str(failure_kind)) if failure_kind is not None else None,
        int(str(attempt_count)),
        str(next_retry_at) if next_retry_at is not None else None,
        content_hash.hex()
        if isinstance(content_hash, bytes)
        else str(content_hash)
        if isinstance(content_hash, str)
        else None,
        str(capture_time) if capture_time is not None else None,
        CaptureTimeSource(str(capture_time_source))
        if capture_time_source is not None
        else None,
        str(attempt_started_at) if attempt_started_at is not None else None,
        str(state_changed_at) if state_changed_at is not None else None,
    )


def backup_ledger(path: Path, destination: Path) -> None:
    if path.resolve() == destination.resolve():
        raise ValueError("Ledger backup must use a separate path")
    destination.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(
        prefix=f".{destination.name}.", dir=destination.parent
    )
    os.close(fd)
    try:
        with sqlite3.connect(path) as source, sqlite3.connect(temporary) as target:
            source.backup(target)
        os.replace(temporary, destination)
    except Exception:
        Path(temporary).unlink(missing_ok=True)
        raise
