from __future__ import annotations

import json
import shutil
import sqlite3
import subprocess
import sys
import threading
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import cast

import pytest

from media_vault_sync.cli import main
from media_vault_sync.dashboard import create_dashboard_server
from media_vault_sync.domain import (
    CaptureTimeSource,
    Result,
    Source,
    Status,
    TransientTransferError,
)
from media_vault_sync.ledger import Ledger, list_poll_runs
from media_vault_sync.locking import exclusive_lock, is_lock_active
from media_vault_sync.pipeline import Cloud, list_items, run_once
from media_vault_sync.poll import PollConfig, poll_once
from media_vault_sync.systemd import SystemdReader, SystemdState


@contextmanager
def _running_dashboard(
    config: Path,
    *,
    systemd: SystemdReader | None = None,
    lock_probe: Callable[[Path], bool] | None = None,
    clock: Callable[[], datetime] | None = None,
) -> Iterator[str]:
    server = create_dashboard_server(
        config,
        "127.0.0.1",
        0,
        systemd=systemd,
        lock_probe=lock_probe,
        clock=clock,
    )
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        host, port = cast(tuple[str, int], server.server_address)
        yield f"http://{host}:{port}"
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


def test_dashboard_migrates_legacy_ledger_without_losing_items(
    tmp_path: Path,
) -> None:
    ledger_path = tmp_path / "ledger.sqlite"
    with sqlite3.connect(ledger_path) as database:
        database.execute(
            "CREATE TABLE items ("
            "id TEXT PRIMARY KEY, source_id TEXT, source_path TEXT NOT NULL, "
            "destination TEXT, staged_path TEXT, pending_path TEXT, status TEXT, "
            "error TEXT, attempt_count INTEGER NOT NULL DEFAULT 0)"
        )
        database.execute(
            "INSERT INTO items VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "legacy-run",
                "Phone-1",
                "photo.jpg",
                "archive/photo.jpg",
                "/private/staging/photo.jpg",
                "_pending/private-id/data",
                "published",
                None,
                1,
            ),
        )

    with Ledger(ledger_path):
        pass
    assert list_poll_runs(ledger_path) == []

    [item] = list_items(ledger_path)
    assert item.id == "legacy-run"
    assert item.source_id == "Phone-1"
    assert item.source_path == "photo.jpg"
    assert item.status == Status.PUBLISHED
    assert item.attempt_started_at is None
    assert item.state_changed_at is None


class NoCloud:
    def upload(self, path: Path, pending: str) -> None:
        raise AssertionError("dashboard polling test must not upload")

    def read_pending(self, pending: str) -> Iterator[bytes]:
        raise AssertionError("dashboard polling test must not read Pending upload")

    def read_archive(self, destination: str) -> Iterator[bytes]:
        raise AssertionError("dashboard polling test must not read Cloud archive")

    def publish(self, pending: str, destination: str) -> None:
        raise AssertionError("dashboard polling test must not publish")

    def publish_backup(self, pending: str, destination: str) -> None:
        raise AssertionError("dashboard polling test must not publish a backup")


class FakeSystemd:
    def __init__(self, state: SystemdState) -> None:
        self.state = state

    def read(self) -> SystemdState:
        return self.state


class MemoryCloud:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def upload(self, path: Path, pending: str) -> None:
        self.objects[pending] = path.read_bytes()

    def read_pending(self, pending: str) -> Iterator[bytes]:
        yield self.objects[pending]

    def read_archive(self, destination: str) -> Iterator[bytes]:
        yield self.objects[destination]

    def publish(self, pending: str, destination: str) -> None:
        self.objects[destination] = self.objects[pending]

    def publish_backup(self, pending: str, destination: str) -> None:
        self.objects[destination] = self.objects[pending]


def test_dashboard_shows_first_poll_observation_as_waiting(tmp_path: Path) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    (inbox / "photo.jpg").write_bytes(b"media")
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger = tmp_path / "ledger.sqlite"
    backup = tmp_path / "ledger.backup"
    observed_at = datetime(2024, 3, 4, 12, 30, tzinfo=timezone.utc)
    poll_once(
        PollConfig({"Phone-1": inbox}, staging, ledger, backup),
        NoCloud(),
        clock=lambda: observed_at.timestamp(),
        notifier=lambda title, message: False,
    )
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    assert document["items"]["status"] == "available"
    assert document["items"]["total"] == 1
    assert document["items"]["rows"] == [
        {
            "source_id": "Phone-1",
            "relative_path": "photo.jpg",
            "state": "waiting",
            "state_label": "Waiting",
            "changed_at": observed_at.isoformat(),
            "attempt_count": 0,
            "attempts": [],
            "failure": None,
            "destination": None,
        }
    ]


def test_dashboard_preserves_published_progress_after_inbox_cleanup(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    media = inbox / "photo.jpg"
    media.write_bytes(b"media")
    staging = tmp_path / "staging"
    ledger = tmp_path / "ledger.sqlite"
    completed_at = datetime(2024, 3, 4, 12, 30, tzinfo=timezone.utc)
    run_once(
        Source("Phone-1", inbox),
        media,
        staging,
        ledger,
        MemoryCloud(),
        now=completed_at,
    )
    assert not media.exists()
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())
        with urllib.request.urlopen(f"{url}/") as response:
            page = response.read().decode()

    [row] = document["items"]["rows"]
    assert row["source_id"] == "Phone-1"
    assert row["relative_path"] == "photo.jpg"
    assert row["state"] == "published"
    assert row["state_label"] == "Published"
    assert row["changed_at"] == completed_at.isoformat()
    assert row["attempt_count"] == 1
    assert [event["state"] for event in row["attempts"][0]["history"]] == [
        "staging",
        "pending",
        "published",
    ]
    assert all(
        event["changed_at"] == completed_at.isoformat()
        for event in row["attempts"][0]["history"]
    )
    assert row["destination"]
    assert "Staging" in page
    assert "Pending upload" in page
    assert "Published" in page
    payload = json.dumps(document)
    assert str(staging) not in payload
    assert "_pending/" not in payload


def test_dashboard_preserves_failed_attempt_when_run_is_skipped(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    media = inbox / "photo.jpg"
    media.write_bytes(b"media")
    staging = tmp_path / "staging"
    ledger = tmp_path / "ledger.sqlite"
    failed_at = datetime(2024, 3, 4, 12, 30, tzinfo=timezone.utc)
    skipped_at = datetime(2024, 3, 4, 12, 45, tzinfo=timezone.utc)

    class InvalidMediaCloud(MemoryCloud):
        def upload(self, path: Path, pending: str) -> None:
            if pending.endswith("/data"):
                raise ValueError("invalid media")
            super().upload(path, pending)

    cloud = InvalidMediaCloud()
    with pytest.raises(ValueError, match="invalid media"):
        run_once(
            Source("Phone-1", inbox),
            media,
            staging,
            ledger,
            cloud,
            now=failed_at,
        )
    run_once(
        Source("Phone-1", inbox),
        media,
        staging,
        ledger,
        cloud,
        now=skipped_at,
    )
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    [row] = document["items"]["rows"]
    assert row["state"] == "skipped"
    assert row["changed_at"] == skipped_at.isoformat()
    assert row["attempt_count"] == 1
    assert [event["state"] for event in row["attempts"][0]["history"]] == [
        "staging",
        "pending",
        "failed",
        "skipped",
    ]
    assert row["failure"] == ("Media requires manual attention; processing is skipped.")
    assert row["attempts"][0]["history"][2]["failure"] == (
        "Media requires manual attention."
    )


def test_dashboard_exposes_retry_time_for_transient_cooldown_skip(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    media = inbox / "photo.jpg"
    media.write_bytes(b"media")
    staging = tmp_path / "staging"
    ledger = tmp_path / "ledger.sqlite"
    failed_at = datetime(2024, 3, 4, 12, 30, tzinfo=timezone.utc)
    skipped_at = datetime(2024, 3, 4, 12, 31, tzinfo=timezone.utc)
    retry_at = datetime(2024, 3, 4, 12, 45, tzinfo=timezone.utc).isoformat()

    class OfflineCloud(MemoryCloud):
        def upload(self, path: Path, pending: str) -> None:
            if pending.endswith("/data"):
                raise OSError("network unavailable")
            super().upload(path, pending)

    cloud = OfflineCloud()
    with pytest.raises(TransientTransferError, match="network unavailable"):
        run_once(
            Source("Phone-1", inbox),
            media,
            staging,
            ledger,
            cloud,
            now=failed_at,
        )
    run_once(
        Source("Phone-1", inbox),
        media,
        staging,
        ledger,
        cloud,
        now=skipped_at,
    )
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    [row] = document["items"]["rows"]
    assert row["state"] == "skipped"
    assert row["failure"] == f"Transfer failed; retry is scheduled for {retry_at}."
    assert row["attempts"][0]["retry_at"] == retry_at


def test_dashboard_filters_latest_media_rows_without_counting_retries(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "phone-1"
    inbox.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger_path = tmp_path / "ledger.sqlite"

    first = datetime(2024, 3, 4, 12, 30, tzinfo=timezone.utc)
    second = datetime(2024, 3, 4, 12, 45, tzinfo=timezone.utc)
    with Ledger(ledger_path, clock=lambda: first) as ledger:
        ledger.start(
            "first-run",
            Source("Phone-1", inbox),
            "photo.jpg",
            "2024/archive/photo.jpg",
            staging / "first-run" / "photo.jpg",
            "_pending/first/data",
            first,
            CaptureTimeSource.FILESYSTEM_MTIME,
            1,
        )
        ledger.update("first-run", Status.PUBLISHED)
    with Ledger(ledger_path, clock=lambda: second) as ledger:
        ledger.start(
            "second-run",
            Source("Phone-1", inbox),
            "photo.jpg",
            "2024/archive/photo.jpg",
            staging / "second-run" / "photo.jpg",
            "_pending/second/data",
            second,
            CaptureTimeSource.FILESYSTEM_MTIME,
            2,
        )
        ledger.update("second-run", Status.FAILED, "transfer failed")
        ledger.start(
            "other-run",
            Source("Phone-2", inbox),
            "other.jpg",
            "2024/archive/other.jpg",
            staging / "other-run" / "other.jpg",
            "_pending/other/data",
            second,
            CaptureTimeSource.FILESYSTEM_MTIME,
            1,
        )
        ledger.update("other-run", Status.PENDING)
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger_path)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
        f'Phone-2 = "{inbox}"\n'
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            all_document = json.loads(response.read())
            all_rows = all_document["items"]["rows"]
        query = "source=Phone-1&state=failed&search=PHOTO&sort=newest"
        with urllib.request.urlopen(f"{url}/api/status?{query}") as response:
            filtered = json.loads(response.read())["items"]

    assert [(row["source_id"], row["relative_path"]) for row in all_rows] == [
        ("Phone-1", "photo.jpg"),
        ("Phone-2", "other.jpg"),
    ]
    assert all_rows[0]["attempt_count"] == 2
    assert len(all_rows[0]["attempts"]) == 2
    assert all_document["sources"][0]["ledger"] == {
        "status": "available",
        "total": 1,
        "by_status": {"failed": 1},
    }
    assert filtered["total"] == 1
    assert filtered["rows"][0]["source_id"] == "Phone-1"
    assert filtered["rows"][0]["state"] == "failed"
    assert filtered["filters"] == {
        "source": "Phone-1",
        "state": "failed",
        "search": "PHOTO",
        "sort": "newest",
    }


def test_dashboard_marks_unsupported_stable_file_for_attention(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    unsupported = inbox / "notes.txt"
    unsupported.write_text("review me")
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger = tmp_path / "ledger.sqlite"
    backup = tmp_path / "ledger.backup"
    poll_config = PollConfig({"Phone-1": inbox}, staging, ledger, backup)
    first_poll = datetime(2024, 3, 4, 12, 30, tzinfo=timezone.utc)
    second_poll = datetime(2024, 3, 4, 12, 45, tzinfo=timezone.utc)
    poll_once(
        poll_config,
        NoCloud(),
        clock=lambda: first_poll.timestamp(),
        notifier=lambda title, message: False,
    )
    poll_once(
        poll_config,
        NoCloud(),
        clock=lambda: second_poll.timestamp(),
        notifier=lambda title, message: False,
    )
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    [row] = document["items"]["rows"]
    assert row["relative_path"] == "notes.txt"
    assert row["state"] == "failed"
    assert row["state_label"] == "Failed"
    assert row["changed_at"] == second_poll.isoformat()
    assert row["attempt_count"] == 0
    assert row["failure"] == "Unsupported stable item requires manual review."
    assert document["sources"][0]["status"] == "degraded"


def test_dashboard_displays_unknown_future_state_as_unrecognized(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger_path = tmp_path / "ledger.sqlite"
    changed_at = datetime(2024, 3, 4, 12, 30, tzinfo=timezone.utc).isoformat()
    with Ledger(ledger_path):
        pass
    with sqlite3.connect(ledger_path) as database:
        database.execute(
            "INSERT INTO items "
            "(id, source_id, source_path, destination, status, attempt_count, "
            "attempt_started_at, state_changed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "future-run",
                "Phone-1",
                "photo.jpg",
                "archive/photo.jpg",
                "awaiting-orbit",
                1,
                changed_at,
                changed_at,
            ),
        )
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger_path)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    [row] = document["items"]["rows"]
    assert row["state"] == "unrecognized"
    assert row["state_label"] == "Unrecognized"
    assert row["state_detail"] == "awaiting-orbit"
    assert document["sources"][0]["status"] == "degraded"


def test_dashboard_cli_prints_exact_url_without_opening_browser(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from media_vault_sync import dashboard

    config = tmp_path / "config.toml"
    config.write_text('[sources]\nPhone-1 = "missing"\n')
    closed = False

    class FakeServer:
        server_address = ("127.0.0.1", 43123)

        def serve_forever(self) -> None:
            pass

        def server_close(self) -> None:
            nonlocal closed
            closed = True

    def create_server(config_path: Path, host: str, port: int) -> FakeServer:
        assert config_path == config
        assert (host, port) == ("127.0.0.1", 43123)
        return FakeServer()

    monkeypatch.setattr(dashboard, "create_dashboard_server", create_server)
    monkeypatch.setattr(
        dashboard.webbrowser,
        "open",
        lambda url: pytest.fail(f"unexpected browser open: {url}"),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "media-vault-sync",
            "dashboard",
            "--config",
            str(config),
            "--port",
            "43123",
        ],
    )

    assert main() == 0
    assert capsys.readouterr().out == "http://127.0.0.1:43123/\n"
    assert closed


def test_dashboard_cli_opens_printed_url_when_requested(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from media_vault_sync import dashboard

    config = tmp_path / "config.toml"
    config.write_text("[sources]\n")

    class FakeServer:
        server_address = ("127.0.0.1", 43123)

        def serve_forever(self) -> None:
            pass

        def server_close(self) -> None:
            pass

    opened: list[str] = []

    def open_url(url: str) -> bool:
        opened.append(url)
        return True

    monkeypatch.setattr(
        dashboard, "create_dashboard_server", lambda *_args: FakeServer()
    )
    monkeypatch.setattr(dashboard.webbrowser, "open", open_url)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "media-vault-sync",
            "dashboard",
            "--config",
            str(config),
            "--port",
            "43123",
            "--open",
        ],
    )

    assert main() == 0
    assert capsys.readouterr().out == "http://127.0.0.1:43123/\n"
    assert opened == ["http://127.0.0.1:43123/"]


@pytest.mark.parametrize(
    ("option", "value", "message"),
    [
        ("--host", "0.0.0.0", "bind address must be loopback-only"),
        ("--port", "70000", "port must be between 1 and 65535"),
    ],
)
def test_dashboard_cli_reports_invalid_network_options(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    option: str,
    value: str,
    message: str,
) -> None:
    config = tmp_path / "config.toml"
    config.write_text("[sources]\n")
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "media-vault-sync",
            "dashboard",
            "--config",
            str(config),
            option,
            value,
        ],
    )

    with pytest.raises(SystemExit) as exit_info:
        main()

    assert exit_info.value.code == 2
    assert message in capsys.readouterr().err


def test_dashboard_exposes_versioned_contract_and_refresh_controls(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger = tmp_path / "ledger.sqlite"
    with Ledger(ledger):
        pass
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())
        with urllib.request.urlopen(f"{url}/") as response:
            page = response.read().decode()

    assert document["version"] == 1
    assert document["contract"] == "media-vault-sync-dashboard-status"
    assert set(document) >= {
        "config",
        "overall",
        "sources",
        "storage",
        "items",
        "poll_runs",
        "scheduler",
    }
    assert "/api/status" in page
    assert "5000" in page
    assert 'id="refresh-dashboard"' in page
    assert 'id="last-refresh"' in page
    assert "fetch(" in page
    assert "<script" in page
    assert "<link" not in page


def test_dashboard_reports_partial_source_health_without_sensitive_details(
    tmp_path: Path,
) -> None:
    good_inbox = tmp_path / "phone-1"
    good_inbox.mkdir()
    (good_inbox / "photo.jpg").write_bytes(b"media")
    missing_inbox = tmp_path / "missing"
    staging = tmp_path / "secret-staging"
    staging.mkdir()
    ledger_path = tmp_path / "ledger.sqlite"
    with Ledger(ledger_path) as ledger:
        ledger.start(
            "run-id",
            Source("Phone-1", good_inbox),
            "photo.jpg",
            "archive/photo.jpg",
            staging / "run-id" / "photo.jpg",
            "_pending/private-id/data",
            datetime(2024, 1, 1, tzinfo=timezone.utc),
            CaptureTimeSource.FILESYSTEM_MTIME,
            1,
        )
        ledger.record_hash("run-id", b"private-hash")
        ledger.update("run-id", Status.PENDING)
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger_path)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{good_inbox}"\n'
        f'Missing = "{missing_inbox}"\n'
        "[azure]\n"
        'account = "private-account"\n'
        'share = "private-share"\n'
        'credentials = "/private/credentials.json"\n'
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    assert document["overall"]["status"] == "degraded"
    assert document["sources"] == [
        {
            "id": "Phone-1",
            "path": str(good_inbox),
            "exists": True,
            "directory": True,
            "readable": True,
            "media_files": 1,
            "status": "healthy",
            "ledger": {"status": "available", "total": 1, "by_status": {"pending": 1}},
        },
        {
            "id": "Missing",
            "path": str(missing_inbox),
            "exists": False,
            "directory": False,
            "readable": False,
            "media_files": None,
            "status": "unavailable",
            "ledger": {"status": "available", "total": 0, "by_status": {}},
        },
    ]
    assert document["storage"]["staging"]["kind"] == "operational"
    assert document["storage"]["ledger"]["kind"] == "operational"
    payload = json.dumps(document)
    for private_value in (
        "private-account",
        "private-share",
        "/private/credentials.json",
        str(staging),
        "_pending",
        "private-hash",
    ):
        assert private_value not in payload


def test_dashboard_html_is_self_contained_and_never_mutates_local_state(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "phone-1"
    inbox.mkdir()
    media = inbox / "photo.jpg"
    media.write_bytes(b"media")
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger = tmp_path / "ledger.sqlite"
    with Ledger(ledger):
        pass
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )
    unchanged = {
        path: (path.stat().st_mtime_ns, path.stat().st_size)
        for path in (config, ledger, media)
    }

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/") as response:
            page = response.read().decode()
            content_security_policy = response.headers["Content-Security-Policy"]
        request = urllib.request.Request(f"{url}/api/status", method="POST")
        with pytest.raises(urllib.error.HTTPError) as error:
            urllib.request.urlopen(request)

    assert error.value.code == 405
    assert "Phone-1" in page
    assert str(inbox) in page
    assert "<script" in page
    assert "<link" not in page
    assert content_security_policy is not None
    assert "default-src 'none'" in content_security_policy
    assert "connect-src 'self'" in content_security_policy
    assert {
        path: (path.stat().st_mtime_ns, path.stat().st_size) for path in unchanged
    } == unchanged


def test_dashboard_refresh_endpoint_is_read_only_across_repeated_requests(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    (inbox / "photo.jpg").write_bytes(b"media")
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger = tmp_path / "ledger.sqlite"
    with Ledger(ledger):
        pass
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )
    unchanged = (ledger.stat().st_mtime_ns, ledger.stat().st_size, ledger.read_bytes())
    systemd = FakeSystemd(
        SystemdState(
            "enabled",
            datetime.now(timezone.utc),
            True,
            "available",
            "success",
            (),
        )
    )

    with _running_dashboard(
        config,
        systemd=systemd,
        lock_probe=lambda path: False,
    ) as url:
        versions = []
        for _ in range(3):
            with urllib.request.urlopen(f"{url}/api/status") as response:
                versions.append(json.loads(response.read())["version"])

    assert versions == [1, 1, 1]
    assert (
        ledger.stat().st_mtime_ns,
        ledger.stat().st_size,
        ledger.read_bytes(),
    ) == unchanged


def test_dashboard_failed_refresh_contract_preserves_stale_data(
    tmp_path: Path,
) -> None:
    config = tmp_path / "config.toml"
    config.write_text("[sources]\n")

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/") as response:
            page = response.read().decode()

    assert "<script src=" not in page
    assert "https://" not in page
    assert "http://" not in page


@pytest.mark.skipif(shutil.which("node") is None, reason="Node is unavailable")
def test_dashboard_executes_auto_manual_and_stale_refresh_without_duplicates(
    tmp_path: Path,
) -> None:
    config = tmp_path / "config.toml"
    config.write_text("[sources]\n")
    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/") as response:
            page = response.read().decode()

    script = page.split("<script>", 1)[1].split("</script>", 1)[0]
    status = {
        "version": 1,
        "contract": "media-vault-sync-dashboard-status",
        "config": {"status": "available", "issues": []},
        "overall": {"status": "healthy"},
        "sources": [
            {
                "id": "Phone-1",
                "path": "/safe/inbox",
                "exists": True,
                "directory": True,
                "readable": True,
                "media_files": 1,
                "status": "healthy",
            }
        ],
        "storage": {
            "staging": {"status": "available"},
            "ledger": {"status": "available"},
        },
        "items": {
            "status": "available",
            "rows": [
                {
                    "source_id": "Phone-1",
                    "relative_path": "photo.jpg",
                    "state_label": "Published",
                    "changed_at": "2024-03-04T12:30:00+00:00",
                    "attempt_count": 1,
                    "failure": None,
                    "destination": "archive/photo.jpg",
                    "attempts": [
                        {
                            "number": 1,
                            "state_label": "Published",
                            "changed_at": "2024-03-04T12:30:00+00:00",
                            "history": [
                                {
                                    "state_label": "Staging",
                                    "changed_at": "2024-03-04T12:30:00+00:00",
                                },
                                {
                                    "state_label": "Published",
                                    "changed_at": "2024-03-04T12:30:00+00:00",
                                },
                            ],
                        }
                    ],
                }
            ],
        },
        "poll_runs": {"status": "available", "rows": []},
        "scheduler": {
            "state_label": "Idle",
            "timer": {
                "label": "Scheduled",
                "next_poll_at": "2024-03-04T12:45:00+00:00",
            },
            "service": {"last_result": "success"},
            "lock": {"status": "unlocked"},
            "latest_completed": None,
        },
    }
    harness = f"""
class FakeElement {{
  constructor(tag = "") {{
    this.tag = tag;
    this.children = [];
    this.listeners = {{}};
    this.textContent = "";
    this.className = "";
    this.classList = {{
      values: new Set(),
      add: value => this.classList.values.add(value),
      remove: value => this.classList.values.delete(value)
    }};
  }}
  append(...children) {{ this.children.push(...children); }}
  replaceChildren(...children) {{ this.children = children; }}
  addEventListener(name, listener) {{ this.listeners[name] = listener; }}
}}
const selectors = {{}};
[
  "main form", ".sources", "table.media-progress tbody",
  "table.poll-runs tbody", "[data-storage]", "[data-config-issues]"
].forEach(selector => selectors[selector] = new FakeElement());
[
  "last-refresh", "refresh-dashboard", "poll-status", "overall",
  "config-status", "scheduler-state", "timer", "next-poll",
  "service-result", "lock-status", "latest-poll", "item-status"
].forEach(id => selectors[id] = new FakeElement());
global.document = {{
  querySelector: selector => {{
    const alias = {{
      "[data-poll-status]": "poll-status",
      "[data-overall]": "overall",
      "[data-config-status]": "config-status",
      "[data-scheduler-state]": "scheduler-state",
      "[data-timer]": "timer",
      "[data-next-poll]": "next-poll",
      "[data-service-result]": "service-result",
      "[data-lock-status]": "lock-status",
      "[data-latest-poll]": "latest-poll",
      "[data-item-status]": "item-status"
    }}[selector];
    return selectors[alias || selector];
  }},
  getElementById: id => selectors[id],
  createElement: tag => new FakeElement(tag)
}};
global.FormData = class {{
  *[Symbol.iterator]() {{
    yield ["source", "Phone-1"];
    yield ["state", "published"];
    yield ["search", "photo"];
    yield ["sort", "newest"];
  }}
}};
let interval;
global.window = {{ setInterval: callback => (interval = callback, 5000) }};
const validStatus = {json.dumps(status)};
const malformedStatus = JSON.parse(JSON.stringify(validStatus));
malformedStatus.items.rows[0].attempts = null;
let fetchCount = 0;
const fetchUrls = [];
global.fetch = async url => {{
  fetchUrls.push(url);
  fetchCount += 1;
  if (fetchCount === 3) {{
    return {{ ok: true, status: 200, json: async () => malformedStatus }};
  }}
  if (fetchCount === 4) throw new Error("offline");
  return {{ ok: true, status: 200, json: async () => validStatus }};
}};
{script}
(async () => {{
  await interval();
  await selectors["refresh-dashboard"].listeners.click();
  if (fetchCount !== 2) throw new Error("manual refresh did not fetch");
  if (!fetchUrls.every(url => url.startsWith("/api/status?source=Phone-1"))) {{
    throw new Error("filters were lost");
  }}
  if (selectors[".sources"].children.length !== 1) {{
    throw new Error("source rows duplicated");
  }}
  const stableChildren = selectors["table.media-progress tbody"].children.slice();
  await interval();
  if (selectors["table.media-progress tbody"].children[0] !== stableChildren[0]) {{
    throw new Error("malformed refresh replaced valid data");
  }}
  await interval();
  if (!selectors["last-refresh"].textContent.includes("stale data")) {{
    throw new Error("stale refresh was not visible");
  }}
}})().catch(error => {{ console.error(error); process.exit(1); }});
"""
    subprocess.run(
        ["node", "-e", harness],
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    )


def test_dashboard_partial_ledger_failure_preserves_other_sections(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger = tmp_path / "broken.sqlite"
    ledger.write_text("not sqlite")
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )
    now = datetime(2024, 3, 4, 12, 30, tzinfo=timezone.utc)
    systemd = FakeSystemd(
        SystemdState(
            "enabled",
            now + timedelta(minutes=15),
            True,
            "available",
            "success",
            (),
        )
    )

    with _running_dashboard(
        config,
        systemd=systemd,
        lock_probe=lambda path: False,
        clock=lambda: now,
    ) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    assert document["items"]["status"] == "unavailable"
    assert document["items"]["rows"] == []
    assert document["poll_runs"]["status"] == "unavailable"
    assert document["sources"][0]["exists"] is True
    assert document["sources"][0]["readable"] is True
    assert document["scheduler"]["timer"]["label"] == "Scheduled"
    assert document["scheduler"]["lock"]["status"] == "unlocked"
    assert document["overall"]["status"] == "degraded"


def test_dashboard_shows_missing_configuration_values_as_degraded(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "phone-1"
    inbox.mkdir()
    config = tmp_path / "config.toml"
    config.write_text(f'[sources]\nPhone-1 = "{inbox}"\n')

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    assert document["config"]["status"] == "degraded"
    assert document["config"]["issues"] == [
        "Operational staging path is not configured.",
        "Operational ledger path is not configured.",
    ]
    assert document["sources"][0]["status"] == "degraded"
    assert document["storage"]["staging"]["status"] == "unavailable"
    assert document["storage"]["ledger"]["status"] == "unavailable"
    assert document["overall"]["status"] == "degraded"


def test_dashboard_shows_unavailable_configuration_instead_of_healthy_zeroes(
    tmp_path: Path,
) -> None:
    with _running_dashboard(tmp_path / "missing.toml") as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    assert document["config"] == {
        "status": "unavailable",
        "issues": ["Configuration is unavailable."],
    }
    assert document["sources"] == []
    assert document["overall"]["status"] == "unavailable"


def test_dashboard_marks_unreadable_sources_without_hiding_readable_sources(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from media_vault_sync import dashboard

    readable = tmp_path / "readable"
    readable.mkdir()
    unreadable = tmp_path / "unreadable"
    unreadable.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger = tmp_path / "ledger.sqlite"
    with Ledger(ledger):
        pass
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Readable = "{readable}"\n'
        f'Unreadable = "{unreadable}"\n'
    )
    real_access = dashboard.os.access
    monkeypatch.setattr(
        dashboard.os,
        "access",
        lambda path, mode: (
            False if Path(path) == unreadable else real_access(path, mode)
        ),
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    assert [source["id"] for source in document["sources"]] == [
        "Readable",
        "Unreadable",
    ]
    assert [source["status"] for source in document["sources"]] == [
        "healthy",
        "unavailable",
    ]
    assert document["overall"]["status"] == "degraded"


def test_dashboard_reports_an_unavailable_ledger_without_zero_counts(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "phone-1"
    inbox.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger = tmp_path / "broken.sqlite"
    ledger.write_text("not sqlite")
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    assert document["storage"]["ledger"]["status"] == "unavailable"
    assert document["sources"][0]["ledger"] == {
        "status": "unavailable",
        "total": None,
        "by_status": {},
    }
    assert document["sources"][0]["status"] == "degraded"
    assert document["overall"]["status"] == "degraded"


def test_dashboard_degrades_a_source_with_failed_ledger_items(tmp_path: Path) -> None:
    inbox = tmp_path / "phone-1"
    inbox.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger_path = tmp_path / "ledger.sqlite"
    with Ledger(ledger_path) as ledger:
        ledger.start(
            "run-id",
            Source("Phone-1", inbox),
            "photo.jpg",
            "archive/photo.jpg",
            staging / "run-id" / "photo.jpg",
            "_pending/private-id/data",
            datetime(2024, 1, 1, tzinfo=timezone.utc),
            CaptureTimeSource.FILESYSTEM_MTIME,
            1,
        )
        ledger.update("run-id", Status.FAILED, "transfer failed")
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger_path)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    assert document["sources"][0]["status"] == "degraded"
    assert document["sources"][0]["ledger"]["by_status"] == {"failed": 1}
    assert document["overall"]["status"] == "degraded"


def test_dashboard_marks_read_only_staging_as_unavailable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from media_vault_sync import dashboard

    inbox = tmp_path / "phone-1"
    inbox.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger_path = tmp_path / "ledger.sqlite"
    with Ledger(ledger_path):
        pass
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger_path)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )
    real_access = dashboard.os.access
    monkeypatch.setattr(
        dashboard.os,
        "access",
        lambda path, mode: (
            False
            if Path(path) == staging and mode & dashboard.os.W_OK
            else real_access(path, mode)
        ),
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    assert document["storage"]["staging"]["status"] == "unavailable"
    assert document["overall"]["status"] == "degraded"


def test_dashboard_shows_enabled_timer_and_idle_recent_poll(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger = tmp_path / "ledger.sqlite"
    now = datetime(2024, 3, 4, 12, 30, tzinfo=timezone.utc)
    finished = datetime(2024, 3, 4, 12, 25, tzinfo=timezone.utc)
    with Ledger(ledger) as database:
        database.start_poll_run("recent-run", finished)
        database.finish_poll_run(
            "recent-run",
            finished,
            seen=2,
            waiting=0,
            published=2,
            failed=0,
            outcome="completed",
            diagnostic="completed_cleanly",
        )
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )
    systemd = FakeSystemd(
        SystemdState(
            "enabled",
            datetime(2024, 3, 4, 12, 45, tzinfo=timezone.utc),
            True,
            "available",
            "success",
            (),
        )
    )

    with _running_dashboard(
        config,
        systemd=systemd,
        lock_probe=lambda path: False,
        clock=lambda: now,
    ) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            scheduler = json.loads(response.read())["scheduler"]

    assert scheduler["status"] == "healthy"
    assert scheduler["state"] == "idle"
    assert scheduler["state_label"] == "Idle"
    assert scheduler["timer"]["status"] == "enabled"
    assert scheduler["timer"]["label"] == "Scheduled"
    assert scheduler["service"]["last_result"] == "success"
    assert scheduler["latest_completed"]["id"] == "recent-run"
    assert scheduler["latest_completed"]["age_seconds"] == 300
    assert scheduler["lock"]["status"] == "unlocked"
    assert "running" not in scheduler["state_label"].casefold()


@pytest.mark.parametrize(
    (
        "timer_status",
        "service_status",
        "service_result",
        "completed_age_minutes",
        "expected_status",
        "expected_state",
    ),
    [
        ("disabled", "available", "success", 1, "disabled", "disabled"),
        ("available", "available", "success", 1, "disabled", "disabled"),
        ("unavailable", "unavailable", None, 1, "unavailable", "unavailable"),
        ("enabled", "available", "exit-code", 1, "failed", "failed"),
        ("enabled", "available", "success", 31, "warning", "overdue"),
        ("enabled", "available", "success", 5, "healthy", "idle"),
    ],
)
def test_dashboard_assembles_scheduler_states_independently(
    tmp_path: Path,
    timer_status: str,
    service_status: str,
    service_result: str | None,
    completed_age_minutes: int,
    expected_status: str,
    expected_state: str,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger_path = tmp_path / "ledger.sqlite"
    now = datetime(2024, 3, 4, 12, 30, tzinfo=timezone.utc)
    finished = now - timedelta(minutes=completed_age_minutes)
    with Ledger(ledger_path) as database:
        database.start_poll_run("latest-run", finished)
        database.finish_poll_run(
            "latest-run",
            finished,
            seen=1,
            waiting=0,
            published=1,
            failed=0,
            outcome="completed",
            diagnostic="completed_cleanly",
        )
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger_path)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )
    systemd = FakeSystemd(
        SystemdState(
            timer_status,
            now.replace(minute=45),
            timer_status == "enabled",
            service_status,
            service_result,
            (),
        )
    )

    with _running_dashboard(
        config,
        systemd=systemd,
        lock_probe=lambda path: False,
        clock=lambda: now,
    ) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    assert document["scheduler"]["status"] == expected_status
    assert document["scheduler"]["state"] == expected_state
    assert document["sources"][0]["status"] == "healthy"
    if timer_status == "unavailable":
        assert document["overall"]["status"] == "degraded"


def test_dashboard_marks_active_lock_as_poll_active_with_latest_poll_visible(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger = tmp_path / "ledger.sqlite"
    now = datetime(2024, 3, 4, 12, 30, tzinfo=timezone.utc)
    finished = datetime(2024, 3, 4, 12, 29, tzinfo=timezone.utc)
    with Ledger(ledger) as database:
        database.start_poll_run("recent-run", finished)
        database.finish_poll_run(
            "recent-run",
            finished,
            seen=3,
            waiting=0,
            published=2,
            failed=1,
            outcome="completed",
            diagnostic="completed_with_item_failures",
        )
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )
    systemd = FakeSystemd(
        SystemdState(
            "enabled", now.replace(minute=45), True, "available", "success", ()
        )
    )

    with _running_dashboard(
        config,
        systemd=systemd,
        lock_probe=lambda path: True,
        clock=lambda: now,
    ) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            scheduler = json.loads(response.read())["scheduler"]

    assert scheduler["state"] == "active"
    assert scheduler["state_label"] == "Poll active"
    assert scheduler["latest_completed"]["id"] == "recent-run"
    assert scheduler["latest_completed"]["diagnostic"] == (
        "completed_with_item_failures"
    )
    assert scheduler["status"] == "healthy"


def test_dashboard_does_not_call_enabled_but_inactive_timer_scheduled(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger = tmp_path / "ledger.sqlite"
    with Ledger(ledger):
        pass
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )
    now = datetime(2024, 3, 4, 12, 30, tzinfo=timezone.utc)
    systemd = FakeSystemd(
        SystemdState(
            "enabled",
            None,
            False,
            "available",
            "success",
            (),
        )
    )

    with _running_dashboard(
        config,
        systemd=systemd,
        lock_probe=lambda path: False,
        clock=lambda: now,
    ) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            scheduler = json.loads(response.read())["scheduler"]

    assert scheduler["timer"]["status"] == "enabled"
    assert scheduler["timer"]["label"] == "Enabled, not scheduled"
    assert scheduler["state"] == "unavailable"


def test_scheduler_finds_completed_poll_beyond_recent_run_limit(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger = tmp_path / "ledger.sqlite"
    now = datetime(2024, 3, 4, 12, 30, tzinfo=timezone.utc)
    completed_at = now - timedelta(minutes=5)
    with Ledger(ledger) as database:
        database.start_poll_run("older-completed", completed_at)
        database.finish_poll_run(
            "older-completed",
            completed_at,
            seen=1,
            waiting=0,
            published=1,
            failed=0,
            outcome="completed",
            diagnostic="completed_cleanly",
        )
        for index in range(55):
            overlap_at = now - timedelta(seconds=55 - index)
            run_id = f"overlap-{index}"
            database.start_poll_run(run_id, overlap_at)
            database.finish_poll_run(
                run_id,
                overlap_at,
                seen=0,
                waiting=0,
                published=0,
                failed=0,
                outcome="overlap",
                diagnostic="another_poll_active",
            )
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )
    systemd = FakeSystemd(
        SystemdState(
            "enabled",
            now + timedelta(minutes=5),
            True,
            "available",
            "success",
            (),
        )
    )

    with _running_dashboard(
        config,
        systemd=systemd,
        lock_probe=lambda path: False,
        clock=lambda: now,
    ) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    assert all(row["id"] != "older-completed" for row in document["poll_runs"]["rows"])
    assert document["scheduler"]["latest_completed"]["id"] == "older-completed"
    assert document["scheduler"]["status"] == "healthy"


def test_lock_probe_uses_acquisition_not_persistent_file_existence(
    tmp_path: Path,
) -> None:
    lock_path = tmp_path / "ledger.sqlite.lock"
    lock_path.touch()

    assert not is_lock_active(lock_path)
    with exclusive_lock(lock_path) as acquired:
        assert acquired
        assert is_lock_active(lock_path)


def test_dashboard_displays_latest_fifty_poll_runs_newest_first(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger = tmp_path / "ledger.sqlite"
    backup = tmp_path / "ledger.backup"
    backup.touch()
    poll_config = PollConfig({"Phone-1": inbox}, staging, ledger, backup)
    times = iter(
        value
        for run_number in range(55)
        for value in (1000.0 + run_number * 2, 1001.0 + run_number * 2)
    )
    for _ in range(55):
        poll_once(
            poll_config,
            NoCloud(),
            clock=lambda: next(times),
            notifier=lambda title, message: False,
        )
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())
        with urllib.request.urlopen(f"{url}/") as response:
            page = response.read().decode()

    assert document["poll_runs"]["status"] == "available"
    assert document["poll_runs"]["total"] == 50
    assert len(document["poll_runs"]["rows"]) == 50
    assert (
        document["poll_runs"]["rows"][0]["started_at"]
        == datetime.fromtimestamp(1108, timezone.utc).isoformat()
    )
    assert (
        document["poll_runs"]["rows"][-1]["started_at"]
        == datetime.fromtimestamp(1010, timezone.utc).isoformat()
    )
    assert all(row["outcome"] == "completed" for row in document["poll_runs"]["rows"])
    assert document["poll_runs"]["rows"][0]["id"] in page


def test_dashboard_marks_missing_poll_run_schema_unavailable(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger = tmp_path / "ledger.sqlite"
    with Ledger(ledger):
        pass
    with sqlite3.connect(ledger) as database:
        database.execute("DROP TABLE poll_runs")
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    assert document["poll_runs"] == {
        "status": "unavailable",
        "total": 0,
        "rows": [],
    }
    assert document["overall"]["status"] == "degraded"


def test_dashboard_marks_malformed_poll_run_values_unavailable(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger = tmp_path / "ledger.sqlite"
    with Ledger(ledger) as database:
        database.start_poll_run(
            "bad-run", datetime(2024, 3, 4, 12, 30, tzinfo=timezone.utc)
        )
    with sqlite3.connect(ledger) as database:
        database.execute(
            "UPDATE poll_runs SET seen = 'not-an-integer' WHERE id = 'bad-run'"
        )
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            document = json.loads(response.read())

    assert document["poll_runs"]["status"] == "unavailable"
    assert document["overall"]["status"] == "degraded"


def test_dashboard_poll_history_exposes_only_safe_run_summary(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    media = inbox / "private-photo.jpg"
    media.write_bytes(b"media")
    staging = tmp_path / "staging"
    staging.mkdir()
    ledger = tmp_path / "ledger.sqlite"
    backup = tmp_path / "ledger.backup"
    backup.touch()
    poll_config = PollConfig({"Phone-1": inbox}, staging, ledger, backup)
    poll_once(
        poll_config,
        NoCloud(),
        clock=lambda: 100,
        notifier=lambda title, message: False,
    )

    def runner(
        source: Source, path: Path, staging: Path, ledger_path: Path, cloud: Cloud
    ) -> Result:
        raise ValueError("secret raw exception payload")

    poll_once(
        poll_config,
        NoCloud(),
        clock=lambda: 101,
        notifier=lambda title, message: False,
        runner=runner,
    )
    config = tmp_path / "config.toml"
    config.write_text(
        f"staging = {str(staging)!r}\n"
        f"ledger = {str(ledger)!r}\n"
        "[sources]\n"
        f'Phone-1 = "{inbox}"\n'
    )

    with _running_dashboard(config) as url:
        with urllib.request.urlopen(f"{url}/api/status") as response:
            history = json.loads(response.read())["poll_runs"]

    payload = json.dumps(history)
    assert history["rows"][0]["diagnostic"] == "completed_with_item_failures"
    assert history["rows"][0]["failed"] == 1
    assert media.name not in payload
    assert "secret raw exception payload" not in payload
