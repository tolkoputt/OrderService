import asyncio
import logging
import signal
import sys
from collections.abc import Sequence

logger = logging.getLogger(__name__)

COMMANDS = (
    ("api", "bin/api.py"),
    ("outbox", "bin/outbox_worker.py"),
    ("consumer", "bin/consumer.py"),
    ("notifications", "bin/notification_worker.py"),
)
SHUTDOWN_TIMEOUT_SECONDS = 10


async def _wait_for_process_or_shutdown(
    processes: Sequence[tuple[str, asyncio.subprocess.Process]],
    shutdown_event: asyncio.Event,
) -> tuple[str, int] | None:
    process_tasks = {
        asyncio.create_task(process.wait()): name for name, process in processes
    }
    shutdown_task = asyncio.create_task(shutdown_event.wait())
    try:
        done, _ = await asyncio.wait(
            (*process_tasks, shutdown_task),
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task, name in process_tasks.items():
            if task in done:
                return name, task.result()
        return None
    finally:
        for task in (*process_tasks, shutdown_task):
            if not task.done():
                task.cancel()
        await asyncio.gather(*process_tasks, shutdown_task, return_exceptions=True)


async def _stop_processes(
    processes: Sequence[tuple[str, asyncio.subprocess.Process]],
) -> None:
    running = [process for _, process in processes if process.returncode is None]
    for process in running:
        process.send_signal(signal.SIGTERM)

    if not running:
        return

    try:
        await asyncio.wait_for(
            asyncio.gather(*(process.wait() for process in running)),
            timeout=SHUTDOWN_TIMEOUT_SECONDS,
        )
    except TimeoutError:
        logger.warning("Processes did not stop gracefully; sending SIGKILL")
        for process in running:
            if process.returncode is None:
                process.kill()
        await asyncio.gather(*(process.wait() for process in running))


async def run_all_processes() -> int:
    loop = asyncio.get_running_loop()
    shutdown_event = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, shutdown_event.set)

    processes: list[tuple[str, asyncio.subprocess.Process]] = []
    try:
        logger.info("Applying database migrations")
        migration = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "alembic",
            "upgrade",
            "head",
        )
        processes.append(("migration", migration))
        migration_result = await _wait_for_process_or_shutdown(
            [("migration", migration)],
            shutdown_event,
        )
        if migration_result is None:
            logger.info("Shutdown requested while applying migrations")
            return 0

        _, migration_status = migration_result
        if migration_status != 0:
            logger.error("Database migrations failed exit_code=%d", migration_status)
            return migration_status

        if shutdown_event.is_set():
            return 0

        for role, script in COMMANDS:
            process = await asyncio.create_subprocess_exec(sys.executable, script)
            processes.append((role, process))
            logger.info("Started process role=%s pid=%d", role, process.pid)

        processes = [
            (name, process) for name, process in processes if name != "migration"
        ]
        completed = await _wait_for_process_or_shutdown(processes, shutdown_event)
        if completed is None:
            logger.info("Shutdown requested; stopping all processes")
            return 0

        role, exit_code = completed
        logger.error(
            "Process exited unexpectedly role=%s exit_code=%d; stopping service",
            role,
            exit_code,
        )
        return exit_code or 1
    finally:
        await _stop_processes(processes)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )
    raise SystemExit(asyncio.run(run_all_processes()))
