import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import watch_source_files


class WatchSourceFilesTests(unittest.TestCase):
    def test_main_reports_missing_postgres_user_before_starting_watcher(self) -> None:
        with (
            patch.dict("os.environ", {"PGUSER": ""}),
            patch("sys.argv", ["watch_source_files.py"]),
            patch.object(watch_source_files, "watch_source_files") as start_watcher,
        ):
            with self.assertRaises(SystemExit) as error:
                watch_source_files.main()

        self.assertEqual(error.exception.code, 2)
        start_watcher.assert_not_called()

    def test_startup_batch_orders_hr_before_finance_within_each_set(self) -> None:
        source_files = [
            Path("finance_salary_updates_2.jsonl"),
            Path("hr_employee_changes_2.csv"),
            Path("finance_salary_updates.jsonl"),
            Path("hr_employee_changes.csv"),
        ]

        self.assertEqual(
            sorted(source_files, key=watch_source_files.source_file_order),
            [
                Path("hr_employee_changes.csv"),
                Path("finance_salary_updates.jsonl"),
                Path("hr_employee_changes_2.csv"),
                Path("finance_salary_updates_2.jsonl"),
            ],
        )

    def test_ingestion_uses_the_watchers_persistent_connection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            source_file = Path(temporary_directory) / "hr_employee_changes.csv"
            source_file.write_text("data", encoding="utf-8")
            connection = object()
            handler = watch_source_files.SourceFileEventHandler({}, threading.Lock(), threading.Event())

            with (
                patch.object(watch_source_files, "wait_until_stable", return_value=True),
                patch.object(watch_source_files, "sha256_file", side_effect=["same-hash", "same-hash"]),
                patch.object(watch_source_files, "load_employees") as load_employees,
            ):
                watch_source_files.ingest_when_ready(source_file, {}, handler, connection)

        load_employees.assert_called_once_with(source_file, connection)

    def test_external_file_is_staged_before_ingestion(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            input_directory = Path(temporary_directory) / "external"
            source_directory = Path(temporary_directory) / "project" / "source_files"
            input_directory.mkdir()
            source_file = input_directory / "employees.jsonl"
            source_file.write_text('{"EmployeeId":1}\n', encoding="utf-8")
            handler = watch_source_files.SourceFileEventHandler({}, threading.Lock(), threading.Event())
            processed_hashes: dict[Path, str] = {}

            with patch.object(watch_source_files, "wait_until_stable", return_value=True), patch.object(
                watch_source_files, "load_employees"
            ) as load_employees:
                watch_source_files.ingest_when_ready(
                    source_file,
                    processed_hashes,
                    handler,
                    source_directory=source_directory,
                )

            staged_file = source_directory / source_file.name
            load_employees.assert_called_once_with(staged_file)
            self.assertEqual(staged_file.read_text(encoding="utf-8"), '{"EmployeeId":1}\n')
            self.assertIn(source_file, processed_hashes)

    def test_new_and_overwritten_jsonl_and_csv_files_are_ingested_once_per_content(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            input_directory = Path(temporary_directory)
            source_directory = input_directory / "source_files"
            source_file = input_directory / "employees.jsonl"
            csv_file = input_directory / "employees.csv"
            stop_event = threading.Event()
            ingested_contents: list[str] = []

            def capture_file(path: Path) -> None:
                ingested_contents.append(path.read_text(encoding="utf-8"))

            watcher_thread = threading.Thread(
                target=watch_source_files.watch_source_files,
                kwargs={
                    "input_directory": input_directory,
                    "source_directory": source_directory,
                    "stop_event": stop_event,
                },
                daemon=True,
            )

            with patch.object(watch_source_files, "load_employees", side_effect=capture_file):
                watcher_thread.start()
                try:
                    source_file.write_text('{"EmployeeId":1}\n', encoding="utf-8")
                    self.assertTrue(self._wait_for_count(ingested_contents, 1))

                    source_file.write_text('{"EmployeeId":2}\n', encoding="utf-8")
                    self.assertTrue(self._wait_for_count(ingested_contents, 2))
                    csv_file.write_text("EmployeeId,Salary\n3,75000\n", encoding="utf-8")
                    self.assertTrue(self._wait_for_count(ingested_contents, 3))
                    time.sleep(2.5)

                    self.assertEqual(
                        ingested_contents,
                        ['{"EmployeeId":1}\n', '{"EmployeeId":2}\n', "EmployeeId,Salary\n3,75000\n"],
                    )
                finally:
                    stop_event.set()
                    watcher_thread.join(timeout=5)

            self.assertFalse(watcher_thread.is_alive())

    @staticmethod
    def _wait_for_count(contents: list[str], expected_count: int, timeout: float = 10.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if len(contents) >= expected_count:
                return True
            time.sleep(0.1)
        return False


if __name__ == "__main__":
    unittest.main()
