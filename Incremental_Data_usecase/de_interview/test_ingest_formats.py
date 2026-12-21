import tempfile
import unittest
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from ingest import read_employees


class IngestFormatTests(unittest.TestCase):
    def test_csv_accepts_snake_case_headers(self) -> None:
        contents = (
            "employee_id,first_name,last_name,department,salary,updated_at\n"
            "42,Ada,Lovelace,Engineering,95000.00,2026-12-21T09:00:00+00:00\n"
        )
        with tempfile.TemporaryDirectory() as temporary_directory:
            csv_path = Path(temporary_directory) / "employees.csv"
            csv_path.write_text(contents, encoding="utf-8")

            employees = read_employees(csv_path)

        self.assertEqual(len(employees), 1)
        self.assertEqual(employees[0][:4], (42, "Ada", "Lovelace", "Engineering"))
        self.assertEqual(employees[0][4], Decimal("95000.00"))
        self.assertEqual(employees[0][5], datetime.fromisoformat("2026-12-21T09:00:00+00:00"))

    def test_csv_rejects_missing_required_columns(self) -> None:
        contents = "EmployeeId,FirstName\n42,Ada\n"
        with tempfile.TemporaryDirectory() as temporary_directory:
            csv_path = Path(temporary_directory) / "employees.csv"
            csv_path.write_text(contents, encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "missing required columns"):
                read_employees(csv_path)


if __name__ == "__main__":
    unittest.main()
