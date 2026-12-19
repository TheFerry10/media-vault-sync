from __future__ import annotations

import argparse
import ipaddress
import json
import logging
import subprocess
import sys
import tomllib
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

from azure.core.exceptions import AzureError

from .dashboard import serve_dashboard
from .exiftool import ExifTool
from .locking import exclusive_lock
from .pipeline import Source, list_failed_items, list_items, run_inbox, run_once
from .poll import PollConfig, poll_once


def _loopback_address(value: str) -> str:
    if value == "localhost":
        return value
    try:
        address = ipaddress.ip_address(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid bind address: {value}") from exc
    if not address.is_loopback:
        raise argparse.ArgumentTypeError("bind address must be loopback-only")
    return value


def _valid_port(value: str) -> int:
    try:
        port = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid port: {value}") from exc
    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError("port must be between 1 and 65535")
    return port


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Process Inbox media and manage archive retries"
    )
    parser.add_argument("--config", type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    ingest = commands.add_parser("run-once")
    ingest.add_argument("source")
    ingest.add_argument("item", help="Path relative to the Source Inbox")
    commands.add_parser("poll")
    retry = commands.add_parser("retry")
    retry.add_argument("source")
    retry.add_argument("item", help="Path relative to the Source Inbox")
    commands.add_parser("process")
    commands.add_parser("status")
    commands.add_parser("review")
    dashboard = commands.add_parser("dashboard")
    dashboard.add_argument("--config", dest="dashboard_config", type=Path)
    dashboard.add_argument("--host", type=_loopback_address, default="127.0.0.1")
    dashboard.add_argument("--port", type=_valid_port, default=8765)
    dashboard.add_argument("--open", action="store_true")
    args = parser.parse_args()

    config_path = (
        args.dashboard_config
        if args.command == "dashboard" and args.dashboard_config is not None
        else args.config
    )
    if config_path is None:
        parser.error("--config is required")

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        if args.command == "dashboard":
            serve_dashboard(
                config_path,
                args.host,
                args.port,
                open_browser=args.open,
            )
            return 0

        with config_path.open("rb") as stream:
            config = tomllib.load(stream)
        ledger = Path(config["ledger"])
        if args.command == "status":
            print(json.dumps([asdict(item) for item in list_items(ledger)], indent=2))
        elif args.command == "review":
            print(
                json.dumps(
                    [asdict(item) for item in list_failed_items(ledger)], indent=2
                )
            )
        else:
            from .azure import AzureFiles

            azure = config["azure"]
            cloud = AzureFiles(
                azure["account"], azure["share"], Path(azure["credentials"])
            )
            if args.command == "poll":
                backup = Path(config.get("ledger_backup", f"{ledger}.backup"))
                max_age = float(config.get("ledger_backup_max_age_hours", 24)) * 3600
                summary = poll_once(
                    PollConfig(
                        {name: Path(path) for name, path in config["sources"].items()},
                        Path(config["staging"]),
                        ledger,
                        backup,
                        max_age,
                    ),
                    cloud,
                )
                print(json.dumps(asdict(summary)))
            elif args.command == "process":
                lock_path = ledger.with_suffix(ledger.suffix + ".lock")
                with exclusive_lock(lock_path) as acquired:
                    if not acquired:
                        raise RuntimeError("Another pipeline run is already active")
                    now = datetime.now(timezone.utc)
                    results = [
                        result
                        for source_id, inbox_path in config["sources"].items()
                        for result in run_inbox(
                            Source(source_id, Path(inbox_path)),
                            Path(config["staging"]),
                            ledger,
                            cloud,
                            ExifTool(),
                            now=now,
                        )
                    ]
                print(json.dumps([asdict(result) for result in results], indent=2))
            else:
                inbox = Path(config["sources"][args.source])
                if Path(args.item).is_absolute():
                    raise ValueError("Item path must be relative to the Source Inbox")
                lock_path = ledger.with_suffix(ledger.suffix + ".lock")
                with exclusive_lock(lock_path) as acquired:
                    if not acquired:
                        raise RuntimeError("Another pipeline run is already active")
                    result = run_once(
                        Source(args.source, inbox),
                        inbox / args.item,
                        Path(config["staging"]),
                        ledger,
                        cloud,
                        ExifTool(),
                        now=datetime.now(timezone.utc),
                        retry=args.command == "retry",
                    )
                print(json.dumps(asdict(result)))
        return 0
    except (
        OSError,
        ValueError,
        KeyError,
        RuntimeError,
        subprocess.SubprocessError,
        AzureError,
    ) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
