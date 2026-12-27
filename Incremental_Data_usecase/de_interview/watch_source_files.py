import argparse
import hashlib
import logging
import os
import re
import shutil
import tempfile
import threading
import time
from pathlib import Path

import psycopg
from watchdog.events import FileSystemEvent, FileSystemEventHandler, FileSystemMovedEvent
from watchdog.observers import Observer

from db import get_connection
from ingest import load_employees

SOURCE_DIRECTORY = Path(__file__).with_name("source_files")
DEFAULT_INPUT_DIRECTORY = Path(__file__).resolve().parents[2] / "staged_files"
QUIET_PERIOD_SECONDS = 1.0
STABILITY_POLL_SECONDS = 0.5
STABLE_CHECKS_REQUIRED = 3
STABILITY_TIMEOUT_SECONDS = 120.0
SUPPORTED_EXTENSIONS = {".jsonl", ".csv"}

logger = logging.getLogger(__name__)


def source_file_order(path: Path) -> tuple[int, int, str]:
    stem = path.stem.casefold()
    sequence_match = re.search(r"_(\d+)$", stem)
    sequence = int(sequence_match.group(1)) if sequence_match else 1
    if stem.startswith("hr_employee_changes"):
        department_order = 0
    elif stem.startswith("finance_salary_updates"):
        department_order = 1
    else:
        department_order = 2
    return sequence, department_order, stem


def connect_to_database() -> psycopg.Connection:
    connection = get_connection()
    try:
        connection.execute("SELECT 1")
        connection.commit()
    except psycopg.Error:
        connection.close()
        raise
    return connection


class SourceFileEventHandler(FileSystemEventHandler):
    def __init__(
        self,
        pending_files: dict[Path, float],
        pending_lock: threading.Lock,
        wake_worker: threading.Event,
    ) -> None:
        self.pending_files = pending_files
        self.pending_lock = pending_lock
        self.wake_worker = wake_worker

    def schedule(self, raw_path: str | bytes) -> None:
        path = Path(os.fsdecode(raw_path))
        if path.suffix.casefold() not in SUPPORTED_EXTENSIONS:
            return

        with self.pending_lock:
            self.pending_files[path] = time.monotonic() + QUIET_PERIOD_SECONDS
        self.wake_worker.set()

    def on_created(self, event: FileSystemEvent) -> None:
        if not event.is_directory:
            self.schedule(event.src_path)

    def on_modified(self, event: FileSystemEvent) -> None:
        if not event.is_directory:
            self.schedule(event.src_path)

    def on_moved(self, event: FileSystemMovedEvent) -> None:
        if not event.is_directory:
            self.schedule(event.dest_path)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def wait_until_stable(path: Path) -> bool:
    deadline = time.monotonic() + STABILITY_TIMEOUT_SECONDS
    previous_state: tuple[int, int] | None = None
    stable_checks = 0

    while time.monotonic() < deadline:
        try:
            stat = path.stat()
        except FileNotFoundError:
            return False

        current_state = (stat.st_size, stat.st_mtime_ns)
        if current_state == previous_state:
            stable_checks += 1
            if stable_checks >= STABLE_CHECKS_REQUIRED:
                return True
        else:
            previous_state = current_state
            stable_checks = 0
        time.sleep(STABILITY_POLL_SECONDS)

    logger.error("File did not become stable before timeout: %s", path)
    return False


def ingest_when_ready(
    path: Path,
    processed_hashes: dict[Path, str],
    handler: SourceFileEventHandler,
    connection: psycopg.Connection | None = None,
    source_directory: Path | None = None,
) -> None:
    if not wait_until_stable(path):
        return

    try:
        current_hash = sha256_file(path)
        if processed_hashes.get(path) == current_hash:
            return

        ingestion_path = path
        if source_directory is not None and path.resolve() != (source_directory / path.name).resolve():
            ingestion_path = stage_source_file(path, source_directory)
            if sha256_file(path) != current_hash or sha256_file(ingestion_path) != current_hash:
                logger.info("Source changed while staging; scheduling its latest contents: %s", path.name)
                handler.schedule(str(path))
                return

        logger.info("Ingesting %s", ingestion_path)
        if connection is None:
            load_employees(ingestion_path)
        else:
            load_employees(ingestion_path, connection)
        if sha256_file(path) == current_hash:
            processed_hashes[path] = current_hash
        else:
            logger.info("File changed during ingestion; scheduling its latest contents: %s", path.name)
            handler.schedule(str(path))
    except (OSError, ValueError, psycopg.Error):
        logger.exception("Could not ingest %s. Fix the file or database issue and save the file again.", path)


def stage_source_file(path: Path, source_directory: Path) -> Path:
    source_directory.mkdir(parents=True, exist_ok=True)
    destination = source_directory / path.name
    temporary_path: Path | None = None

    try:
        with tempfile.NamedTemporaryFile(
            dir=source_directory,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as staged_file:
            temporary_path = Path(staged_file.name)
            with path.open("rb") as source_file:
                shutil.copyfileobj(source_file, staged_file)
            staged_file.flush()
            os.fsync(staged_file.fileno())

        os.replace(temporary_path, destination)
        return destination
    finally:
        if temporary_path is not None and temporary_path.exists():
            temporary_path.unlink()


def watch_source_files(
    input_directory: Path = DEFAULT_INPUT_DIRECTORY,
    source_directory: Path = SOURCE_DIRECTORY,
    stop_event: threading.Event | None = None,
    connection: psycopg.Connection | None = None,
) -> None:
    input_directory.mkdir(parents=True, exist_ok=True)
    source_directory.mkdir(parents=True, exist_ok=True)
    stop_event = stop_event or threading.Event()
    pending_files: dict[Path, float] = {}
    pending_lock = threading.Lock()
    wake_worker = threading.Event()
    handler = SourceFileEventHandler(pending_files, pending_lock, wake_worker)
    observer = Observer()

    observer.schedule(handler, str(input_directory), recursive=False)
    observer.start()
    logger.info(
        "Watching %s for new or changed .jsonl/.csv files; staging them in %s. Press Ctrl+C to stop.",
        input_directory,
        source_directory,
    )

    try:
        for path in input_directory.iterdir():
            if path.is_file() and path.suffix.casefold() in SUPPORTED_EXTENSIONS:
                handler.schedule(str(path))

        processed_hashes: dict[Path, str] = {}
        while not stop_event.is_set():
            wake_worker.wait(timeout=0.5)
            wake_worker.clear()

            now = time.monotonic()
            with pending_lock:
                ready_files = sorted(
                    (path for path, due in pending_files.items() if due <= now),
                    key=source_file_order,
                )
                for path in ready_files:
                    del pending_files[path]

            for path in ready_files:
                ingest_when_ready(path, processed_hashes, handler, connection, source_directory)
    except KeyboardInterrupt:
        logger.info("Stopping source-file watcher.")
    finally:
        observer.stop()
        observer.join()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Watch an external delivery folder, stage employee files, and ingest them into PostgreSQL."
    )
    parser.add_argument(
        "--input-directory",
        type=Path,
        default=DEFAULT_INPUT_DIRECTORY,
        help="External folder to watch (defaults to staged_files next to mahendra).",
    )
    parser.add_argument(
        "--source-directory",
        type=Path,
        default=SOURCE_DIRECTORY,
        help="Project folder for staged files (defaults to source_files next to this script).",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        connection = connect_to_database()
    except (ValueError, psycopg.Error) as exc:
        parser.error(f"Cannot connect to PostgreSQL: {exc}")

    try:
        logger.info("Connected to PostgreSQL; keeping the connection open while watching.")
        watch_source_files(args.input_directory, args.source_directory, connection=connection)
    finally:
        connection.close()


if __name__ == "__main__":
    main()
