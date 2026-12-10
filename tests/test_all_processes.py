import asyncio
import sys
from unittest.mock import patch

from bin.all_processes import COMMANDS, run_all_processes


class FakeProcess:
    def __init__(self, role: str, exit_code: int | None = None) -> None:
        self.role = role
        self.pid = len(role)
        self.returncode = None
        self._exit_code = exit_code
        self._finished = asyncio.Event()

    async def wait(self) -> int:
        if self._exit_code is not None:
            self.returncode = self._exit_code
            return self._exit_code
        await self._finished.wait()
        return self.returncode or 0

    def send_signal(self, sig: int) -> None:
        del sig
        self.returncode = -15
        self._finished.set()

    def kill(self) -> None:
        self.returncode = -9
        self._finished.set()


def test_supervisor_starts_every_process_and_stops_all_on_unexpected_exit() -> None:
    async def run() -> None:
        commands: list[tuple[str, ...]] = []
        processes: list[FakeProcess] = []

        async def fake_create_subprocess_exec(*command: str) -> FakeProcess:
            commands.append(command)
            if command[1:4] == ("-m", "alembic", "upgrade"):
                process = FakeProcess("migration", exit_code=0)
            else:
                role = command[-1]
                process = FakeProcess(
                    role,
                    exit_code=0 if role == "bin/api.py" else None,
                )
            processes.append(process)
            return process

        with patch(
            "bin.all_processes.asyncio.create_subprocess_exec",
            new=fake_create_subprocess_exec,
        ):
            exit_code = await run_all_processes()

        assert exit_code == 1
        assert commands[0] == (
            sys.executable,
            "-m",
            "alembic",
            "upgrade",
            "head",
        )
        assert [command[-1] for command in commands[1:]] == [
            script for _, script in COMMANDS
        ]
        assert all(process.returncode is not None for process in processes)

    asyncio.run(run())


def test_supervisor_does_not_start_services_if_migration_fails() -> None:
    async def run() -> None:
        commands: list[tuple[str, ...]] = []

        async def fake_create_subprocess_exec(*command: str) -> FakeProcess:
            commands.append(command)
            return FakeProcess("migration", exit_code=2)

        with patch(
            "bin.all_processes.asyncio.create_subprocess_exec",
            new=fake_create_subprocess_exec,
        ):
            exit_code = await run_all_processes()

        assert exit_code == 2
        assert len(commands) == 1

    asyncio.run(run())
