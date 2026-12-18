from __future__ import annotations

import html
import json
import os as os
import socket
import stat
import tomllib
import webbrowser as webbrowser
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import cast
from urllib.parse import urlsplit

from .domain import MEDIA_EXTENSIONS
from .ledger import LedgerUnavailableError, aggregate_status_counts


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


def dashboard_status(config_path: Path) -> dict[str, object]:
    config = _config(config_path)
    if config.ledger is None:
        ledger_status, ledger_counts = "unavailable", {}
    else:
        try:
            ledger_counts = aggregate_status_counts(config.ledger)
        except LedgerUnavailableError:
            ledger_status, ledger_counts = "unavailable", {}
        else:
            ledger_status = "available"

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
        elif ledger_status != "available" or by_status.get("failed", 0):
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
    return {
        "config": {"status": config_status, "issues": list(config.issues)},
        "overall": {
            "status": _overall_status(config, sources, storage),
        },
        "sources": sources,
        "storage": storage,
    }


def _render_dashboard(status: dict[str, object]) -> str:
    overall = cast(dict[str, object], status["overall"])
    config = cast(dict[str, object], status["config"])
    sources = cast(list[dict[str, object]], status["sources"])
    storage = cast(dict[str, dict[str, object]], status["storage"])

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
</style>
</head>
<body>
<header>
<h1>Media Vault Sync</h1>
<p>Overall: <strong>{html.escape(str(overall["status"]))}</strong></p>
<p>Configuration: <strong>{html.escape(str(config["status"]))}</strong></p>
<h2>Operational storage</h2><ul>{storage_cards}</ul>
</header>
<main><h2>Source Inboxes</h2><section class="sources">{"".join(source_cards)}</section></main>
<footer><h2>Configuration issues</h2><ul>{issue_list}</ul></footer>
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
    ) -> None:
        self.config_path = config_path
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
        path = urlsplit(self.path).path
        if path not in {"/", "/api/status"}:
            self.send_error(404)
            return
        status = dashboard_status(self.server.config_path)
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
            "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; "
            "form-action 'none'",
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


def create_dashboard_server(config_path: Path, host: str, port: int) -> DashboardServer:
    server_type = _DashboardIPv6Server if ":" in host else DashboardServer
    return server_type((host, port), _DashboardHandler, config_path)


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
