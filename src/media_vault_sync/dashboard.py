from __future__ import annotations

import html
import json
import os as os
import socket
import stat
import tomllib
import webbrowser as webbrowser
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import cast
from urllib.parse import parse_qs, urlsplit

from .domain import MEDIA_EXTENSIONS, parse_instant
from .ledger import (
    IntakeObservation,
    LedgerUnavailableError,
    PollRun,
    ProgressAttempt,
    ProgressSnapshot,
    ProgressTransition,
    latest_completed_poll,
    list_poll_runs,
    read_progress,
)
from .locking import is_lock_active
from .systemd import LocalSystemd, SystemdReader, SystemdState

_STATE_LABELS = {
    "staging": "Staging",
    "pending": "Pending upload",
    "failed": "Failed",
    "skipped": "Skipped",
    "waiting": "Waiting",
    "published": "Published",
}


@dataclass(frozen=True, slots=True)
class ConfiguredSource:
    source_id: str
    inbox: Path | None


@dataclass(frozen=True, slots=True)
class DashboardConfig:
    sources: tuple[ConfiguredSource, ...]
    staging: Path | None
    ledger: Path | None
    issues: tuple[str, ...]
    available: bool


@dataclass(frozen=True, slots=True)
class PathHealth:
    exists: bool | None
    directory: bool | None
    readable: bool
    media_files: int | None


@dataclass(frozen=True, slots=True)
class DashboardFilters:
    source: str = ""
    state: str = ""
    search: str = ""
    sort: str = "newest"


SchedulerClock = Callable[[], datetime]
LockProbe = Callable[[Path], bool]


def _config(config_path: Path) -> DashboardConfig:
    try:
        with config_path.open("rb") as stream:
            values = tomllib.load(stream)
    except OSError:
        return DashboardConfig(
            (), None, None, ("Configuration is unavailable.",), False
        )
    except tomllib.TOMLDecodeError:
        return DashboardConfig((), None, None, ("Configuration is invalid.",), False)

    issues: list[str] = []
    raw_sources = values.get("sources")
    sources: list[ConfiguredSource] = []
    if isinstance(raw_sources, dict):
        for source_id, raw_path in raw_sources.items():
            if not source_id:
                issues.append("A Source ID is empty.")
                continue
            if isinstance(raw_path, str) and raw_path:
                sources.append(ConfiguredSource(source_id, Path(raw_path)))
            else:
                sources.append(ConfiguredSource(source_id, None))
                issues.append(f"Source {source_id} has no valid Inbox path.")
        if not sources:
            issues.append("No Source Inboxes are configured.")
    else:
        issues.append("No Source Inboxes are configured.")

    staging = _configured_path(values, "staging", issues)
    ledger = _configured_path(values, "ledger", issues)
    return DashboardConfig(tuple(sources), staging, ledger, tuple(issues), True)


def _configured_path(
    values: dict[str, object], name: str, issues: list[str]
) -> Path | None:
    raw_path = values.get(name)
    if not isinstance(raw_path, str) or not raw_path:
        issues.append(f"Operational {name} path is not configured.")
        return None
    return Path(raw_path)


def _inspect_path(path: Path, *, writable: bool = False) -> PathHealth:
    try:
        path_stat = path.stat()
    except FileNotFoundError:
        return PathHealth(False, False, False, None)
    except OSError:
        return PathHealth(None, None, False, None)

    directory = stat.S_ISDIR(path_stat.st_mode)
    access_mode = os.R_OK | os.X_OK | (os.W_OK if writable else 0)
    if not directory or not os.access(path, access_mode):
        return PathHealth(True, directory, False, None)

    media_files = 0
    try:
        with os.scandir(path) as entries:
            for entry in entries:
                if (
                    entry.is_file(follow_symlinks=False)
                    and Path(entry.name).suffix.lower() in MEDIA_EXTENSIONS
                ):
                    media_files += 1
    except OSError:
        return PathHealth(True, True, False, None)
    return PathHealth(True, True, True, media_files)


def _failure_summary(
    state: str,
    failure_kind: str | None,
    next_retry_at: str | None,
) -> str | None:
    if state not in {"failed", "skipped"}:
        return None
    if failure_kind == "transient":
        if next_retry_at is not None:
            return f"Transfer failed; retry is scheduled for {next_retry_at}."
        return "Transfer failed; retry remains pending."
    if failure_kind == "permanent":
        return (
            "Media requires manual attention; processing is skipped."
            if state == "skipped"
            else "Media requires manual attention."
        )
    if failure_kind == "unknown":
        return "Unsupported stable item requires manual review."
    return "Failure details are unavailable."


def _public_state(state: str) -> tuple[str, str]:
    if state in _STATE_LABELS:
        return state, _STATE_LABELS[state]
    return "unrecognized", "Unrecognized"


def _transition_dict(transition: ProgressTransition) -> dict[str, object]:
    raw_state = transition.state
    state, state_label = _public_state(raw_state)
    value: dict[str, object] = {
        "state": state,
        "state_label": state_label,
        "changed_at": transition.changed_at,
        "failure": _failure_summary(
            raw_state, transition.failure_kind, transition.next_retry_at
        ),
    }
    if raw_state not in _STATE_LABELS:
        value["state_detail"] = raw_state
    return value


def _attempt_dict(attempt: ProgressAttempt, number: int) -> dict[str, object]:
    raw_state = attempt.state
    state, state_label = _public_state(raw_state)
    value: dict[str, object] = {
        "number": number,
        "state": state,
        "state_label": state_label,
        "started_at": attempt.started_at,
        "changed_at": attempt.changed_at,
        "failure": _failure_summary(
            raw_state, attempt.failure_kind, attempt.next_retry_at
        ),
        "retry_at": attempt.next_retry_at,
        "destination": attempt.destination,
        "history": [_transition_dict(item) for item in attempt.transitions],
    }
    if raw_state not in _STATE_LABELS:
        value["state_detail"] = raw_state
    return value


def _timestamp(value: str | None) -> datetime:
    return parse_instant(value) or datetime.min.replace(tzinfo=timezone.utc)


def _relative_observation(
    config: DashboardConfig, observation: IntakeObservation
) -> str | None:
    source = next(
        (
            configured
            for configured in config.sources
            if configured.source_id == observation.source_id
        ),
        None,
    )
    if source is None or source.inbox is None:
        return None
    try:
        return (
            Path(observation.path)
            .resolve(strict=False)
            .relative_to(source.inbox.resolve(strict=False))
            .as_posix()
        )
    except (OSError, ValueError):
        return None


def _progress_rows(
    config: DashboardConfig,
    progress: ProgressSnapshot,
    filters: DashboardFilters,
) -> list[dict[str, object]]:
    grouped: dict[tuple[str, str], list[ProgressAttempt]] = {}
    for attempt in progress.attempts:
        grouped.setdefault((attempt.source_id, attempt.source_path), []).append(attempt)

    rows: dict[tuple[str, str], dict[str, object]] = {}
    for (source_id, relative_path), attempts in grouped.items():
        latest = attempts[-1]
        raw_state = latest.state
        state, state_label = _public_state(raw_state)
        row: dict[str, object] = {
            "source_id": source_id,
            "relative_path": relative_path or "(unavailable)",
            "state": state,
            "state_label": state_label,
            "changed_at": latest.changed_at,
            "attempt_count": len(attempts),
            "attempts": [
                _attempt_dict(attempt, number)
                for number, attempt in enumerate(attempts, start=1)
            ],
            "failure": _failure_summary(
                raw_state, latest.failure_kind, latest.next_retry_at
            ),
            "destination": latest.destination,
        }
        if raw_state not in _STATE_LABELS:
            row["state_detail"] = raw_state
        rows[(source_id, relative_path)] = row

    for observation in progress.observations:
        observed_path = _relative_observation(config, observation)
        if observed_path is None:
            continue
        key = (observation.source_id, observed_path)
        current = rows.get(key)
        if current is not None and _timestamp(observation.observed_at) <= _timestamp(
            cast(str | None, current["changed_at"])
        ):
            continue
        state = "waiting"
        failure: str | None = None
        if observation.stable_runs >= 2 and observation.failure_kind is not None:
            state = "failed"
            failure = _failure_summary(state, observation.failure_kind, None)
        row = {
            "source_id": observation.source_id,
            "relative_path": observed_path,
            "state": state,
            "state_label": _STATE_LABELS[state],
            "changed_at": observation.observed_at,
            "attempt_count": len(cast(list[object], current["attempts"]))
            if current is not None
            else 0,
            "attempts": current["attempts"] if current is not None else [],
            "failure": failure,
            "destination": current["destination"] if current is not None else None,
        }
        rows[key] = row

    source_filter = filters.source.casefold()
    state_filter = filters.state.casefold()
    search_filter = filters.search.casefold()
    result = [
        row
        for row in rows.values()
        if (not source_filter or str(row["source_id"]).casefold() == source_filter)
        and (not state_filter or str(row["state"]).casefold() == state_filter)
        and (not search_filter or search_filter in str(row["relative_path"]).casefold())
    ]
    result.sort(
        key=lambda row: _timestamp(cast(str | None, row["changed_at"])),
        reverse=filters.sort != "oldest",
    )
    return result


def _overall_status(
    config: DashboardConfig,
    sources: list[dict[str, object]],
    storage: dict[str, dict[str, object]],
) -> str:
    if not config.available or not sources:
        return "unavailable"
    source_statuses = [str(source["status"]) for source in sources]
    if all(status == "unavailable" for status in source_statuses):
        return "unavailable"
    storage_unavailable = any(
        item["status"] == "unavailable" for item in storage.values()
    )
    if (
        config.issues
        or storage_unavailable
        or any(status != "healthy" for status in source_statuses)
    ):
        return "degraded"
    return "healthy"


def _scheduler_status(
    config: DashboardConfig,
    latest_run: PollRun | None,
    poll_run_status: str,
    systemd: SystemdReader,
    lock_probe: LockProbe,
    clock: SchedulerClock,
) -> dict[str, object]:
    now = clock().astimezone(timezone.utc)
    try:
        systemd_state = systemd.read()
    except (OSError, RuntimeError):
        systemd_state = SystemdState(
            "unavailable",
            None,
            None,
            "unavailable",
            None,
            ("Scheduler state could not be read.",),
        )

    lock_status = "unavailable"
    lock_issues: list[str] = []
    if config.ledger is not None:
        try:
            lock_status = (
                "active"
                if lock_probe(config.ledger.with_suffix(config.ledger.suffix + ".lock"))
                else "unlocked"
            )
        except OSError:
            lock_issues.append("Pipeline lock state could not be read.")

    latest_completed: dict[str, object] | None = None
    if latest_run is not None and latest_run.finished_at is not None:
        finished_at = parse_instant(latest_run.finished_at)
        latest_completed = {
            "id": latest_run.id,
            "outcome": latest_run.outcome,
            "diagnostic": latest_run.diagnostic,
            "finished_at": latest_run.finished_at,
            "age_seconds": int(max(0, (now - finished_at).total_seconds()))
            if finished_at is not None
            else None,
        }

    latest_age = (
        latest_completed.get("age_seconds") if latest_completed is not None else None
    )
    dependencies_available = (
        systemd_state.timer_status != "unavailable"
        and systemd_state.service_status == "available"
        and poll_run_status == "available"
        and lock_status != "unavailable"
    )
    service_failed = systemd_state.last_service_result not in {None, "success"}

    timer_scheduled = (
        systemd_state.timer_status == "enabled"
        and systemd_state.timer_active is True
        and systemd_state.next_poll_at is not None
    )
    if systemd_state.timer_status in {"disabled", "available"}:
        status, state, state_label = "disabled", "disabled", "Disabled"
    elif not dependencies_available:
        status, state, state_label = "unavailable", "unavailable", "Unavailable"
    elif service_failed:
        status, state, state_label = "failed", "failed", "Failed"
    elif lock_status == "active":
        status, state, state_label = "healthy", "active", "Poll active"
    elif not timer_scheduled:
        status, state, state_label = "warning", "unavailable", "Unavailable"
    elif not isinstance(latest_age, int) or latest_age > 30 * 60:
        status, state, state_label = "warning", "overdue", "Overdue"
    else:
        status, state, state_label = "healthy", "idle", "Idle"

    if lock_status == "active":
        state, state_label = "active", "Poll active"

    issues = list(systemd_state.issues)
    issues.extend(lock_issues)
    if poll_run_status != "available":
        issues.append("Recent poll history is unavailable.")
    return {
        "status": status,
        "state": state,
        "state_label": state_label,
        "timer": {
            "status": systemd_state.timer_status,
            "label": (
                "Scheduled"
                if timer_scheduled
                else "Enabled, not scheduled"
                if systemd_state.timer_status == "enabled"
                else systemd_state.timer_status.title()
            ),
            "next_poll_at": systemd_state.next_poll_at.isoformat()
            if systemd_state.next_poll_at is not None
            else None,
        },
        "service": {
            "status": systemd_state.service_status,
            "last_result": systemd_state.last_service_result,
        },
        "lock": {"status": lock_status},
        "latest_completed": latest_completed,
        "issues": issues,
    }


def dashboard_status(
    config_path: Path,
    filters: DashboardFilters = DashboardFilters(),
    *,
    systemd: SystemdReader | None = None,
    lock_probe: LockProbe | None = None,
    clock: SchedulerClock | None = None,
) -> dict[str, object]:
    config = _config(config_path)
    if config.ledger is None:
        ledger_status = "unavailable"
        progress = ProgressSnapshot((), ())
    else:
        try:
            progress = read_progress(config.ledger)
        except LedgerUnavailableError:
            ledger_status = "unavailable"
            progress = ProgressSnapshot((), ())
        else:
            ledger_status = "available"
    if config.ledger is None:
        poll_run_status = "unavailable"
        poll_runs = []
        latest_poll = None
    else:
        try:
            poll_runs = list_poll_runs(config.ledger)
            latest_poll = latest_completed_poll(config.ledger)
        except LedgerUnavailableError:
            poll_run_status = "unavailable"
            poll_runs = []
            latest_poll = None
        else:
            poll_run_status = "available"
    all_item_rows = _progress_rows(config, progress, DashboardFilters())
    ledger_counts: dict[str, dict[str, int]] = {}
    for row in all_item_rows:
        source_counts = ledger_counts.setdefault(str(row["source_id"]), {})
        state = str(row["state"])
        source_counts[state] = source_counts.get(state, 0) + 1
    degraded_sources = {
        str(row["source_id"])
        for row in all_item_rows
        if row["state"] in {"failed", "skipped", "unrecognized"}
    }

    sources: list[dict[str, object]] = []
    for configured in config.sources:
        if configured.inbox is None:
            path_health = PathHealth(None, None, False, None)
            path = None
        else:
            path_health = _inspect_path(configured.inbox)
            path = str(configured.inbox)
        by_status = (
            ledger_counts.get(configured.source_id, {})
            if ledger_status == "available"
            else {}
        )
        if not path_health.directory or not path_health.readable:
            source_status = "unavailable"
        elif (
            ledger_status != "available"
            or configured.source_id in degraded_sources
            or any(
                state not in {"staging", "pending", "published"} for state in by_status
            )
        ):
            source_status = "degraded"
        else:
            source_status = "healthy"
        sources.append(
            {
                "id": configured.source_id,
                "path": path,
                "exists": path_health.exists,
                "directory": path_health.directory,
                "readable": path_health.readable,
                "media_files": path_health.media_files,
                "status": source_status,
                "ledger": {
                    "status": ledger_status,
                    "total": sum(by_status.values())
                    if ledger_status == "available"
                    else None,
                    "by_status": by_status,
                },
            }
        )

    staging_health = (
        _inspect_path(config.staging, writable=True)
        if config.staging is not None
        else None
    )
    storage: dict[str, dict[str, object]] = {
        "staging": {
            "kind": "operational",
            "configured": config.staging is not None,
            "status": (
                "available"
                if staging_health is not None
                and staging_health.directory
                and staging_health.readable
                else "unavailable"
            ),
        },
        "ledger": {
            "kind": "operational",
            "configured": config.ledger is not None,
            "status": ledger_status,
        },
    }
    config_status = (
        "available" if config.available and not config.issues else "degraded"
    )
    if not config.available:
        config_status = "unavailable"
    item_rows = _progress_rows(config, progress, filters)
    scheduler = _scheduler_status(
        config,
        latest_poll,
        poll_run_status,
        systemd or LocalSystemd(),
        lock_probe or is_lock_active,
        clock or (lambda: datetime.now(timezone.utc)),
    )
    overall_status = _overall_status(config, sources, storage)
    if overall_status == "healthy" and scheduler["status"] != "healthy":
        overall_status = "degraded"
    return {
        "version": 1,
        "contract": "media-vault-sync-dashboard-status",
        "config": {"status": config_status, "issues": list(config.issues)},
        "overall": {
            "status": overall_status,
        },
        "sources": sources,
        "storage": storage,
        "items": {
            "status": ledger_status,
            "total": len(item_rows),
            "rows": item_rows,
            "filters": {
                "source": filters.source,
                "state": filters.state,
                "search": filters.search,
                "sort": filters.sort,
            },
        },
        "poll_runs": {
            "status": poll_run_status,
            "total": len(poll_runs),
            "rows": [
                {
                    "id": run.id,
                    "started_at": run.started_at,
                    "finished_at": run.finished_at,
                    "seen": run.seen,
                    "waiting": run.waiting,
                    "published": run.published,
                    "failed": run.failed,
                    "outcome": run.outcome,
                    "diagnostic": run.diagnostic,
                }
                for run in poll_runs
            ],
        },
        "scheduler": scheduler,
    }


def _render_dashboard(status: dict[str, object]) -> str:
    overall = cast(dict[str, object], status["overall"])
    config = cast(dict[str, object], status["config"])
    sources = cast(list[dict[str, object]], status["sources"])
    storage = cast(dict[str, dict[str, object]], status["storage"])
    items = cast(dict[str, object], status["items"])
    item_rows = cast(list[dict[str, object]], items["rows"])
    active_filters = cast(dict[str, str], items["filters"])
    poll_runs = cast(dict[str, object], status["poll_runs"])
    poll_rows = cast(list[dict[str, object]], poll_runs["rows"])
    scheduler = cast(dict[str, object], status["scheduler"])
    timer = cast(dict[str, object], scheduler["timer"])
    service = cast(dict[str, object], scheduler["service"])
    lock_state = cast(dict[str, object], scheduler["lock"])
    latest_poll = scheduler["latest_completed"]
    latest_poll_card = (
        "<p data-latest-poll>Latest completed: "
        f"{html.escape(str(cast(dict[str, object], latest_poll)['finished_at']))} "
        f"({html.escape(str(cast(dict[str, object], latest_poll)['age_seconds']))} seconds ago, "
        f"{html.escape(str(cast(dict[str, object], latest_poll)['outcome']))})</p>"
        if latest_poll is not None
        else "<p data-latest-poll>Latest completed: unavailable</p>"
    )

    source_cards = []
    for source in sources:
        source_cards.append(
            "<article>"
            f"<h2>{html.escape(str(source['id']))}</h2>"
            f"<p class='path'>{html.escape(str(source['path']))}</p>"
            f"<p><strong>{html.escape(str(source['status']))}</strong></p>"
            f"<dl><dt>Exists</dt><dd>{html.escape(str(source['exists']))}</dd>"
            f"<dt>Directory</dt><dd>{html.escape(str(source['directory']))}</dd>"
            f"<dt>Readable</dt><dd>{html.escape(str(source['readable']))}</dd>"
            f"<dt>Media files</dt><dd>{html.escape(str(source['media_files']))}</dd>"
            "</dl></article>"
        )
    if not source_cards:
        source_cards.append("<p>No Source Inbox health is available.</p>")

    media_rows = []
    for row in item_rows:
        attempts = cast(list[dict[str, object]], row["attempts"])
        attempt_rows = []
        for attempt in attempts:
            changes = cast(list[dict[str, object]], attempt["history"])
            change_rows = "".join(
                "<li>"
                f"{html.escape(str(change['state_label']))} at "
                f"{html.escape(str(change['changed_at']))}"
                "</li>"
                for change in changes
            )
            attempt_rows.append(
                f"<li>Attempt {html.escape(str(attempt['number']))}: "
                f"{html.escape(str(attempt['state_label']))}"
                f" at {html.escape(str(attempt['changed_at']))}"
                f"<ul>{change_rows}</ul>"
                f"{
                    '<div>' + html.escape(str(attempt['failure'])) + '</div>'
                    if attempt['failure'] is not None
                    else ''
                }</li>"
            )
        history = (
            f"<details><summary>{len(attempts)} attempt(s)</summary>"
            f"<ol>{''.join(attempt_rows)}</ol></details>"
            if attempts
            else "0 attempts"
        )
        media_rows.append(
            "<tr>"
            f"<td>{html.escape(str(row['source_id']))}</td>"
            f"<td class='path'>{html.escape(str(row['relative_path']))}</td>"
            f"<td>{html.escape(str(row['state_label']))}</td>"
            f"<td>{html.escape(str(row['changed_at']))}</td>"
            f"<td>{html.escape(str(row['attempt_count']))}</td>"
            f"<td>{html.escape(str(row['failure']))}</td>"
            f"<td class='path'>{html.escape(str(row['destination']))}</td>"
            f"<td>{history}</td>"
            "</tr>"
        )
    if not media_rows:
        media_rows.append("<tr><td colspan='8'>No matching media progress.</td></tr>")
    recent_runs = "".join(
        "<tr>"
        f"<td class='path'>{html.escape(str(run['id']))}</td>"
        f"<td>{html.escape(str(run['started_at']))}</td>"
        f"<td>{html.escape(str(run['finished_at']))}</td>"
        f"<td>{html.escape(str(run['outcome']))}</td>"
        f"<td>{html.escape(str(run['seen']))}</td>"
        f"<td>{html.escape(str(run['waiting']))}</td>"
        f"<td>{html.escape(str(run['published']))}</td>"
        f"<td>{html.escape(str(run['failed']))}</td>"
        f"<td>{html.escape(str(run['diagnostic']))}</td>"
        "</tr>"
        for run in poll_rows
    )
    if not recent_runs:
        recent_runs = "<tr><td colspan='9'>No recent poll history available.</td></tr>"

    storage_cards = "".join(
        "<li>"
        f"{html.escape(name)}: {html.escape(str(details['status']))}"
        " (operational storage)"
        "</li>"
        for name, details in storage.items()
    )
    issues = cast(list[str], config["issues"])
    issue_list = (
        "".join(f"<li>{html.escape(issue)}</li>" for issue in issues) or "<li>None</li>"
    )
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Media Vault Sync dashboard</title>
<style>
:root {{ color-scheme: light dark; font-family: system-ui, sans-serif; }}
body {{ margin: 0 auto; max-width: 72rem; padding: 2rem; }}
header, article {{ border: 1px solid #8886; border-radius: .75rem; padding: 1rem; }}
.sources {{ display: grid; gap: 1rem; grid-template-columns: repeat(auto-fit, minmax(18rem, 1fr)); }}
.path {{ overflow-wrap: anywhere; font-family: ui-monospace, monospace; }}
dl {{ display: grid; grid-template-columns: max-content 1fr; gap: .35rem 1rem; }}
dt {{ font-weight: 600; }}
.refresh-status {{ margin: .5rem 0; }}
.stale {{ color: #b45309; }}
</style>
</head>
<body>
<header>
<h1>Media Vault Sync</h1>
<p id="last-refresh" class="refresh-status">Last synchronized: initial page load</p>
<button id="refresh-dashboard" type="button">Refresh now</button>
<p>Overall: <strong data-overall>{html.escape(str(overall["status"]))}</strong></p>
<p>Configuration: <strong data-config-status>{html.escape(str(config["status"]))}</strong></p>
<h2>Operational storage</h2><ul data-storage>{storage_cards}</ul>
<section>
<h2>Scheduler</h2>
<p><strong data-scheduler-state>{html.escape(str(scheduler["state_label"]))}</strong></p>
<p>Timer: <span data-timer>{html.escape(str(timer["label"]))}</span>; next scheduled: <span data-next-poll>{html.escape(str(timer["next_poll_at"]))}</span></p>
<p>Last service result: <span data-service-result>{html.escape(str(service["last_result"]))}</span></p>
<p>Lock: <span data-lock-status>{html.escape(str(lock_state["status"]))}</span></p>
{latest_poll_card}
</section>
</header>
<main>
<h2>Source Inboxes</h2>
<section class="sources">{"".join(source_cards)}</section>
<h2>Media progress</h2>
<p data-item-status>Status: {html.escape(str(items["status"]))}</p>
<form method="get">
<label>Source <input name="source" value="{html.escape(active_filters["source"])}"></label>
<label>State <input name="state" value="{html.escape(active_filters["state"])}"></label>
<label>Relative path <input name="search" value="{html.escape(active_filters["search"])}"></label>
<label>Sort <select name="sort">
<option value="newest"{" selected" if active_filters["sort"] != "oldest" else ""}>Newest first</option>
<option value="oldest"{" selected" if active_filters["sort"] == "oldest" else ""}>Oldest first</option>
</select></label>
<button type="submit">Apply</button>
</form>
<table class="media-progress">
<thead><tr><th>Source</th><th>Relative path</th><th>State</th><th>Last change</th><th>Attempts</th><th>Failure</th><th>Cloud archive destination</th><th>History</th></tr></thead>
<tbody>{"".join(media_rows)}</tbody>
</table>
<h2>Recent poll runs</h2>
<p data-poll-status>Status: {html.escape(str(poll_runs["status"]))}</p>
<table class="poll-runs">
<thead><tr><th>Run ID</th><th>Started</th><th>Finished</th><th>Outcome</th><th>Seen</th><th>Waiting</th><th>Published</th><th>Failed</th><th>Summary</th></tr></thead>
<tbody>{recent_runs}</tbody>
</table>
</main>
<footer><h2>Configuration issues</h2><ul data-config-issues>{issue_list}</ul></footer>
<script>
(() => {{
  const endpoint = "/api/status";
  const form = document.querySelector("main form");
  const indicator = document.getElementById("last-refresh");
  let refreshing = false;

  function refreshUrl() {{
    const values = new URLSearchParams(new FormData(form));
    return `${{endpoint}}?${{values.toString()}}`;
  }}

  async function refreshStatus() {{
    if (refreshing) return;
    refreshing = true;
    indicator.classList.remove("stale");
    indicator.textContent = "Synchronizing...";
    try {{
      const response = await fetch(refreshUrl(), {{ cache: "no-store" }});
      if (!response.ok) throw new Error(`HTTP ${{response.status}}`);
      const status = await response.json();
      validateStatus(status);
      applyStatus(status);
      indicator.textContent = `Last synchronized: ${{new Date().toLocaleString()}}`;
    }} catch (error) {{
      indicator.classList.add("stale");
      indicator.textContent = `Refresh failed; showing stale data: ${{error.message}}`;
    }} finally {{
      refreshing = false;
    }}
  }}

  function replaceChildren(selector, rows) {{
    const body = document.querySelector(selector);
    body.replaceChildren(...rows);
  }}

  function cell(value, className = "") {{
    const item = document.createElement("td");
    item.textContent = value == null ? "None" : String(value);
    if (className) item.className = className;
    return item;
  }}

  function validateStatus(status) {{
    if (status.version !== 1 ||
        status.contract !== "media-vault-sync-dashboard-status" ||
        !Array.isArray(status.sources) ||
        !status.items || !Array.isArray(status.items.rows) ||
        !status.poll_runs || !Array.isArray(status.poll_runs.rows) ||
        !status.storage || !status.config || !status.overall ||
        !status.scheduler || !status.scheduler.timer ||
        !status.scheduler.service || !status.scheduler.lock) {{
      throw new Error("Incompatible status contract");
    }}
  }}

  function buildView(status) {{
    const sourceCards = status.sources.map(source => {{
      const article = document.createElement("article");
      const title = document.createElement("h2");
      title.textContent = source.id;
      const path = document.createElement("p");
      path.className = "path";
      path.textContent = source.path;
      const state = document.createElement("p");
      state.textContent = source.status;
      const details = document.createElement("dl");
      [
        ["Exists", source.exists],
        ["Directory", source.directory],
        ["Readable", source.readable],
        ["Media files", source.media_files]
      ].forEach(([label, value]) => {{
        const term = document.createElement("dt");
        term.textContent = label;
        const detail = document.createElement("dd");
        detail.textContent = value == null ? "None" : String(value);
        details.append(term, detail);
      }});
      article.append(title, path, state, details);
      return article;
    }});
    const mediaRows = status.items.rows.map(row => {{
      const element = document.createElement("tr");
      const history = document.createElement("td");
      const details = document.createElement("details");
      const summary = document.createElement("summary");
      summary.textContent = `${{row.attempt_count}} attempt(s)`;
      const attempts = document.createElement("ol");
      for (const attempt of row.attempts) {{
        const attemptItem = document.createElement("li");
        attemptItem.textContent =
          `Attempt ${{attempt.number}}: ${{attempt.state_label}} at ${{attempt.changed_at}}`;
        const changes = document.createElement("ul");
        for (const change of attempt.history) {{
          const changeItem = document.createElement("li");
          changeItem.textContent =
            `${{change.state_label}} at ${{change.changed_at}}`;
          changes.append(changeItem);
        }}
        attemptItem.append(changes);
        attempts.append(attemptItem);
      }}
      details.append(summary, attempts);
      history.append(details);
      element.append(
        cell(row.source_id), cell(row.relative_path, "path"),
        cell(row.state_label), cell(row.changed_at),
        cell(row.attempt_count), cell(row.failure),
        cell(row.destination, "path"), history
      );
      return element;
    }});

    const pollRows = status.poll_runs.rows.map(run => {{
      const element = document.createElement("tr");
      element.append(
        cell(run.id, "path"), cell(run.started_at), cell(run.finished_at),
        cell(run.outcome), cell(run.seen), cell(run.waiting),
        cell(run.published), cell(run.failed), cell(run.diagnostic)
      );
      return element;
    }});

    const storageRows = Object.entries(status.storage).map(([name, value]) => {{
      const item = document.createElement("li");
      item.textContent = `${{name}}: ${{value.status}} (operational storage)`;
      return item;
    }});
    const issues = status.config.issues.map(message => {{
      const item = document.createElement("li");
      item.textContent = message;
      return item;
    }});
    return {{ sourceCards, mediaRows, pollRows, storageRows, issues }};
  }}

  function applyStatus(status) {{
    const view = buildView(status);
    replaceChildren(".sources", view.sourceCards);
    replaceChildren("table.media-progress tbody", view.mediaRows);
    replaceChildren("table.poll-runs tbody", view.pollRows);
    replaceChildren("[data-storage]", view.storageRows);
    replaceChildren("[data-config-issues]", view.issues);
    document.querySelector("[data-poll-status]").textContent =
      `Status: ${{status.poll_runs.status}}`;
    document.querySelector("[data-overall]").textContent = status.overall.status;
    document.querySelector("[data-config-status]").textContent = status.config.status;
    document.querySelector("[data-scheduler-state]").textContent =
      status.scheduler.state_label;
    document.querySelector("[data-timer]").textContent = status.scheduler.timer.label;
    document.querySelector("[data-next-poll]").textContent =
      status.scheduler.timer.next_poll_at;
    document.querySelector("[data-service-result]").textContent =
      status.scheduler.service.last_result;
    document.querySelector("[data-lock-status]").textContent =
      status.scheduler.lock.status;
    const latest = status.scheduler.latest_completed;
    document.querySelector("[data-latest-poll]").textContent = latest
      ? `Latest completed: ${{latest.finished_at}} (${{latest.age_seconds}} seconds ago, ${{latest.outcome}})`
      : "Latest completed: unavailable";
    document.querySelector("[data-item-status]").textContent =
      `Status: ${{status.items.status}}`;
  }}

  form.addEventListener("submit", event => {{
    event.preventDefault();
    refreshStatus();
  }});
  document.getElementById("refresh-dashboard")
    .addEventListener("click", refreshStatus);
  window.setInterval(refreshStatus, 5000);
}})();
</script>
</body>
</html>
"""


class DashboardServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        handler_class: type[BaseHTTPRequestHandler],
        config_path: Path,
        systemd: SystemdReader,
        lock_probe: LockProbe,
        clock: SchedulerClock,
    ) -> None:
        self.config_path = config_path
        self.systemd = systemd
        self.lock_probe = lock_probe
        self.clock = clock
        super().__init__(server_address, handler_class)


class _DashboardIPv6Server(DashboardServer):
    address_family = socket.AF_INET6


class _DashboardHandler(BaseHTTPRequestHandler):
    server: DashboardServer

    def do_GET(self) -> None:
        self._respond(head_only=False)

    def do_HEAD(self) -> None:
        self._respond(head_only=True)

    def do_POST(self) -> None:
        self._method_not_allowed()

    def do_PUT(self) -> None:
        self._method_not_allowed()

    def do_PATCH(self) -> None:
        self._method_not_allowed()

    def do_DELETE(self) -> None:
        self._method_not_allowed()

    def _respond(self, *, head_only: bool) -> None:
        split_url = urlsplit(self.path)
        path = split_url.path
        if path not in {"/", "/api/status"}:
            self.send_error(404)
            return
        parameters = parse_qs(split_url.query, keep_blank_values=True)

        def parameter(name: str, default: str = "") -> str:
            values = parameters.get(name)
            return values[0] if values else default

        filters = DashboardFilters(
            source=parameter("source"),
            state=parameter("state"),
            search=parameter("search"),
            sort=parameter("sort", "newest"),
        )
        status = dashboard_status(
            self.server.config_path,
            filters,
            systemd=self.server.systemd,
            lock_probe=self.server.lock_probe,
            clock=self.server.clock,
        )
        if path == "/api/status":
            body = json.dumps(status, separators=(",", ":")).encode("utf-8")
            content_type = "application/json; charset=utf-8"
        else:
            body = _render_dashboard(status).encode("utf-8")
            content_type = "text/html; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; "
            "connect-src 'self'; base-uri 'none'; form-action 'none'",
        )
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.end_headers()
        if not head_only:
            self.wfile.write(body)

    def _method_not_allowed(self) -> None:
        self.send_response(405)
        self.send_header("Allow", "GET, HEAD")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:
        return


def create_dashboard_server(
    config_path: Path,
    host: str,
    port: int,
    *,
    systemd: SystemdReader | None = None,
    lock_probe: LockProbe | None = None,
    clock: SchedulerClock | None = None,
) -> DashboardServer:
    server_type = _DashboardIPv6Server if ":" in host else DashboardServer
    return server_type(
        (host, port),
        _DashboardHandler,
        config_path,
        systemd or LocalSystemd(),
        lock_probe or is_lock_active,
        clock or (lambda: datetime.now(timezone.utc)),
    )


def serve_dashboard(
    config_path: Path, host: str, port: int, *, open_browser: bool = False
) -> None:
    server = create_dashboard_server(config_path, host, port)
    bound_host = str(server.server_address[0])
    bound_port = int(server.server_address[1])
    display_host = f"[{bound_host}]" if ":" in bound_host else bound_host
    url = f"http://{display_host}:{bound_port}/"
    print(url, flush=True)
    if open_browser and not webbrowser.open(url):
        server.server_close()
        raise RuntimeError(f"Could not open dashboard URL: {url}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
