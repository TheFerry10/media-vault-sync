from __future__ import annotations

import subprocess
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from .domain import parse_unix_microseconds


@dataclass(frozen=True, slots=True)
class SystemdState:
    timer_status: str
    next_poll_at: datetime | None
    timer_active: bool | None
    service_status: str
    last_service_result: str | None
    issues: tuple[str, ...]


class SystemdReader(Protocol):
    def read(self) -> SystemdState: ...


class LocalSystemd:
    def __init__(self, executable: str = "systemctl") -> None:
        self.executable = executable

    def read(self) -> SystemdState:
        timer, timer_issue = self._show(
            "media-vault-sync.timer",
            "LoadState",
            "UnitFileState",
            "NextElapseUSecRealtime",
            "ActiveState",
        )
        service, service_issue = self._show(
            "media-vault-sync.service",
            "LoadState",
            "Result",
        )
        issues = tuple(
            issue for issue in (timer_issue, service_issue) if issue is not None
        )

        timer_status = "unavailable"
        next_poll_at: datetime | None = None
        if timer is not None and timer.get("LoadState") == "loaded":
            unit_file_state = timer.get("UnitFileState")
            if unit_file_state in {
                "enabled",
                "enabled-runtime",
                "linked",
                "linked-runtime",
            }:
                timer_status = "enabled"
            elif unit_file_state in {"disabled", "masked", "indirect"}:
                timer_status = "disabled"
            else:
                timer_status = "available"
            next_poll_at = parse_unix_microseconds(timer.get("NextElapseUSecRealtime"))
        timer_active = (
            timer.get("ActiveState") == "active"
            if timer is not None and timer.get("ActiveState") in {"active", "inactive"}
            else None
        )

        service_status = (
            "available"
            if service is not None and service.get("LoadState") == "loaded"
            else "unavailable"
        )
        last_service_result = (
            service.get("Result")
            if service is not None and service.get("Result") not in {"", "n/a"}
            else None
        )
        return SystemdState(
            timer_status,
            next_poll_at,
            timer_active,
            service_status,
            last_service_result,
            issues,
        )

    def _show(
        self, unit: str, *properties: str
    ) -> tuple[dict[str, str] | None, str | None]:
        command = [
            self.executable,
            "--user",
            "show",
            unit,
            "--no-pager",
            *(f"--property={property_name}" for property_name in properties),
        ]
        try:
            completed = subprocess.run(
                command,
                shell=False,
                check=True,
                capture_output=True,
                text=True,
                timeout=10,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            return None, f"{unit} state could not be read: {type(exc).__name__}"
        values = {
            key: value
            for line in completed.stdout.splitlines()
            if "=" in line
            for key, value in (line.split("=", 1),)
        }
        return values, None
