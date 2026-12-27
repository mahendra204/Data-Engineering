import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime
from decimal import Decimal
from io import StringIO
from pathlib import Path
from unittest.mock import MagicMock, patch

from ingest import DELETE_SQL, EMPLOYEE_EXISTS_SQL, MERGE_SQL, load_employees, read_employees


class IngestFormatTests(unittest.TestCase):
    def test_csv_accepts_snake_case_headers(self) -> None:
        contents = (
            "employee_id,first_name,last_name,department,salary,updated_at,is_active\n"
            "42,Ada,Lovelace,Engineering,95000.00,2026-12-21T09:00:00+00:00,A\n"
        )
        with tempfile.TemporaryDirectory() as temporary_directory:
            csv_path = Path(temporary_directory) / "employees.csv"
            csv_path.write_text(contents, encoding="utf-8")

            employees = read_employees(csv_path)

        self.assertEqual(len(employees), 1)
        self.assertEqual(employees[0].employee_id, 42)
        self.assertEqual(employees[0].is_active, "A")
        self.assertEqual(employees[0].first_name, "Ada")
        self.assertEqual(employees[0].last_name, "Lovelace")
        self.assertEqual(employees[0].department, "Engineering")
        self.assertEqual(employees[0].salary, Decimal("95000.00"))
        self.assertEqual(employees[0].updated_at, datetime.fromisoformat("2026-12-21T09:00:00+00:00"))

    def test_jsonl_delete_record_needs_only_employee_id_and_status(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            jsonl_path = Path(temporary_directory) / "employees.jsonl"
            jsonl_path.write_text('{"EmployeeId":42,"IsActive":"D"}\n', encoding="utf-8")

            employees = read_employees(jsonl_path)

        self.assertEqual(employees[0].employee_id, 42)
        self.assertEqual(employees[0].is_active, "D")
        self.assertIsNone(employees[0].first_name)

    def test_csv_accepts_a_partial_salary_update(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            csv_path = Path(temporary_directory) / "finance_salary_updates.csv"
            csv_path.write_text("EmployeeId,Salary,IsActive\n42,96000.00,A\n", encoding="utf-8")

            employees = read_employees(csv_path)

        self.assertEqual(employees[0].employee_id, 42)
        self.assertEqual(employees[0].salary, Decimal("96000.00"))
        self.assertIsNone(employees[0].first_name)

    def test_supplied_sample_feeds_are_valid(self) -> None:
        sample_directory = Path(__file__).resolve().parents[2] / "staged_files"
        for sample_path in sample_directory.iterdir():
            if sample_path.suffix.casefold() not in {".csv", ".jsonl"}:
                continue
            with self.subTest(sample=sample_path.name):
                self.assertTrue(read_employees(sample_path))

    def test_ingestion_deletes_merges_and_applies_partial_updates(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            jsonl_path = Path(temporary_directory) / "employees.jsonl"
            jsonl_path.write_text(
                '{"EmployeeId":42,"IsActive":"D"}\n'
                '{"EmployeeId":43,"FirstName":"Ada","LastName":"Lovelace",'
                '"Department":"Engineering","Salary":95000.00,'
                '"UpdatedAt":"2026-12-21T09:00:00+00:00","IsActive":"A"}\n'
                '{"EmployeeId":44,"Salary":96000.00,"IsActive":"A"}\n',
                encoding="utf-8",
            )
            connection = MagicMock()
            cursor = connection.cursor.return_value.__enter__.return_value
            cursor.rowcount = 1
            cursor.fetchall.return_value = []
            output = StringIO()

            with patch("ingest.get_connection") as get_connection, patch(
                "ingest.create_schema_and_table"
            ), redirect_stdout(output):
                get_connection.return_value.__enter__.return_value = connection
                load_employees(jsonl_path)

        self.assertIn("Inserted or updated: 2", output.getvalue())
        self.assertIn("Deleted: 1", output.getvalue())
        self.assertIn("Unchanged: 0", output.getvalue())
        calls = cursor.execute.call_args_list
        self.assertEqual(calls[0].args, (DELETE_SQL, (42,)))
        self.assertEqual(calls[1].args[0], MERGE_SQL)
        self.assertEqual(
            calls[1].args[1],
            (
                43,
                "Ada",
                "Lovelace",
                "Engineering",
                Decimal("95000.00"),
                datetime.fromisoformat("2026-12-21T09:00:00+00:00"),
            ),
        )
        self.assertEqual(
            calls[2].args,
            (
                "UPDATE de_interview.employees SET (salary) = (%s) "
                "WHERE employee_id = %s AND (salary) IS DISTINCT FROM (%s)",
                (Decimal("96000.00"), 44, Decimal("96000.00")),
            ),
        )

    def test_load_uses_supplied_persistent_connection_without_closing_it(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            jsonl_path = Path(temporary_directory) / "employees.jsonl"
            jsonl_path.write_text(
                '{"EmployeeId":43,"FirstName":"Ada","LastName":"Lovelace",'
                '"Department":"Engineering","Salary":95000.00,'
                '"UpdatedAt":"2026-12-21T09:00:00+00:00","IsActive":"A"}\n',
                encoding="utf-8",
            )
            connection = MagicMock()
            cursor = connection.cursor.return_value.__enter__.return_value
            cursor.rowcount = 1
            cursor.fetchall.return_value = []

            with patch("ingest.get_connection") as get_connection, redirect_stdout(StringIO()):
                load_employees(jsonl_path, connection)

        get_connection.assert_not_called()
        connection.transaction.assert_called_once_with()
        connection.close.assert_not_called()

    def test_unknown_partial_update_is_skipped_and_other_updates_continue(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            jsonl_path = Path(temporary_directory) / "employees.jsonl"
            jsonl_path.write_text(
                '{"EmployeeId":99,"Salary":96000.00,"IsActive":"A"}\n'
                '{"EmployeeId":42,"Salary":97000.00,"IsActive":"A"}\n',
                encoding="utf-8",
            )
            connection = MagicMock()
            cursor = connection.cursor.return_value.__enter__.return_value
            cursor.rowcount = 0
            cursor.fetchone.return_value = (False,)

            def execute(statement: str, parameters: tuple[object, ...] | None = None) -> None:
                if statement.startswith("UPDATE"):
                    cursor.rowcount = 0 if parameters[1] == 99 else 1

            with (
                patch("ingest.get_connection") as get_connection,
                patch("ingest.create_schema_and_table"),
                redirect_stdout(StringIO()) as output,
            ):
                get_connection.return_value.__enter__.return_value = connection
                cursor.execute.side_effect = execute
                load_employees(jsonl_path)

        self.assertIn("Inserted or updated: 1", output.getvalue())
        self.assertIn("Skipped (unknown employee): 1", output.getvalue())
        self.assertIn("Unchanged: 0", output.getvalue())
        self.assertEqual(cursor.execute.call_args_list[1].args, (EMPLOYEE_EXISTS_SQL, (99,)))

    def test_csv_rejects_missing_required_columns(self) -> None:
        contents = "EmployeeId,FirstName\n42,Ada\n"
        with tempfile.TemporaryDirectory() as temporary_directory:
            csv_path = Path(temporary_directory) / "employees.csv"
            csv_path.write_text(contents, encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "missing required columns"):
                read_employees(csv_path)


if __name__ == "__main__":
    unittest.main()
