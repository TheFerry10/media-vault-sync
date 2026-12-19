from __future__ import annotations

import subprocess
from datetime import datetime, timezone

import pytest

from media_vault_sync.systemd import LocalSystemd


def test_local_systemd_reads_user_timer_and_service_without_shell(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    next_poll = datetime(2024, 3, 4, 12, 45, tzinfo=timezone.utc)
    commands: list[list[str]] = []

    def run(
        command: list[str],
        *,
        shell: bool,
        check: bool,
        capture_output: bool,
        text: bool,
        timeout: int,
    ) -> subprocess.CompletedProcess[str]:
        commands.append(command)
        assert not shell
        assert check
        assert capture_output
        assert text
        assert timeout == 10
        stdout = (
            "LoadState=loaded\n"
            "UnitFileState=enabled\n"
            f"NextElapseUSecRealtime={int(next_poll.timestamp() * 1_000_000)}\n"
            "ActiveState=active\n"
            if any("timer" in argument for argument in command)
            else "LoadState=loaded\nResult=success\n"
        )
        return subprocess.CompletedProcess(command, 0, stdout, "")

    monkeypatch.setattr(subprocess, "run", run)

    state = LocalSystemd().read()

    assert state.timer_status == "enabled"
    assert state.next_poll_at == next_poll
    assert state.timer_active
    assert state.service_status == "available"
    assert state.last_service_result == "success"
    assert state.issues == ()
    assert len(commands) == 2
    assert all("--user" in command and "show" in command for command in commands)


def test_local_systemd_reports_command_failure_as_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unavailable(
        command: list[str],
        *,
        shell: bool,
        check: bool,
        capture_output: bool,
        text: bool,
        timeout: int,
    ) -> subprocess.CompletedProcess[str]:
        raise FileNotFoundError(command[0])

    monkeypatch.setattr(subprocess, "run", unavailable)

    state = LocalSystemd("/missing/systemctl").read()

    assert state.timer_status == "unavailable"
    assert state.service_status == "unavailable"
    assert len(state.issues) == 2
