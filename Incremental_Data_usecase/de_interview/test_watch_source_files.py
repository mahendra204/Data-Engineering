import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import watch_source_files


class WatchSourceFilesTests(unittest.TestCase):
    def test_new_and_overwritten_jsonl_and_csv_files_are_ingested_once_per_content(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            source_directory = Path(temporary_directory)
            source_file = source_directory / "employees.jsonl"
            csv_file = source_directory / "employees.csv"
            stop_event = threading.Event()
            ingested_contents: list[str] = []

            def capture_file(path: Path) -> None:
                ingested_contents.append(path.read_text(encoding="utf-8"))

            watcher_thread = threading.Thread(
                target=watch_source_files.watch_source_files,
                kwargs={"source_directory": source_directory, "stop_event": stop_event},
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
