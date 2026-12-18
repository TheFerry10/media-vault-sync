from __future__ import annotations

import json
import sys
import threading
import urllib.error
import urllib.request
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import cast

import pytest

from media_vault_sync.cli import main
from media_vault_sync.dashboard import create_dashboard_server
from media_vault_sync.domain import CaptureTimeSource, Source, Status
from media_vault_sync.ledger import Ledger


@contextmanager
def _running_dashboard(config: Path) -> Iterator[str]:
    server = create_dashboard_server(config, "127.0.0.1", 0)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        host, port = cast(tuple[str, int], server.server_address)
        yield f"http://{host}:{port}"
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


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
        "photo.jpg",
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
    assert "<script" not in page
    assert "<link" not in page
    assert content_security_policy is not None
    assert "default-src 'none'" in content_security_policy
    assert {
        path: (path.stat().st_mtime_ns, path.stat().st_size) for path in unchanged
    } == unchanged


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
