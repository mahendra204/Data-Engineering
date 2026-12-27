import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime
from decimal import Decimal
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from db import CREATE_EMPLOYEES_TABLE_SQL, create_schema_and_table
from ingest import (
    DELETE_SQL,
    EMPLOYEE_EXISTS_SQL,
    MERGE_SQL,
    coerce_extra_value,
    infer_postgres_type,
    load_employees,
    read_employees,
)


class IngestFormatTests(unittest.TestCase):
    def test_existing_table_migrates_source_timestamp_only_once(self) -> None:
        connection = MagicMock()
        connection.execute.return_value.fetchone.side_effect = [(False,), (True,)]

        create_schema_and_table(connection)
        create_schema_and_table(connection)

        statements = [call.args[0] for call in connection.execute.call_args_list]
        self.assertIn("updated_date TIMESTAMPTZ NOT NULL", CREATE_EMPLOYEES_TABLE_SQL)
        self.assertIn("updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP", CREATE_EMPLOYEES_TABLE_SQL)
        self.assertEqual(
            statements.count(f"UPDATE de_interview.employees SET updated_date = updated_at"),
            1,
        )
        self.assertEqual(
            statements.count("UPDATE de_interview.employees SET updated_at = CURRENT_TIMESTAMP"),
            1,
        )

    def test_csv_accepts_snake_case_headers(self) -> None:
        contents = (
            "employee_id,first_name,last_name,department,salary,updated_date,is_active\n"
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
        self.assertEqual(employees[0].updated_date, datetime.fromisoformat("2026-12-21T09:00:00+00:00"))

    def test_legacy_updated_at_header_maps_to_source_updated_date(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            csv_path = Path(temporary_directory) / "legacy_feed.csv"
            csv_path.write_text(
                "EmployeeId,UpdatedAt,IsActive\n"
                "42,2026-12-21T09:00:00+00:00,A\n",
                encoding="utf-8",
            )

            employees = read_employees(csv_path)

        self.assertEqual(
            employees[0].updated_date,
            datetime.fromisoformat("2026-12-21T09:00:00+00:00"),
        )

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

    def test_csv_preserves_new_columns_as_normalized_extra_fields(self) -> None:
        contents = (
            "EmployeeId,Salary,IsActive,Location Name\n"
            "42,96000.00,A,Bangalore\n"
        )
        with tempfile.TemporaryDirectory() as temporary_directory:
            csv_path = Path(temporary_directory) / "finance_salary_updates.csv"
            csv_path.write_text(contents, encoding="utf-8")

            employees = read_employees(csv_path)

        self.assertEqual(employees[0].extra_fields, {"location_name": "Bangalore"})

    def test_blank_json_extra_value_is_not_treated_as_an_update(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            jsonl_path = Path(temporary_directory) / "employees.jsonl"
            jsonl_path.write_text(
                '{"EmployeeId":42,"Salary":96000.00,"IsActive":"A",'
                '"FirstName":null,"Location":null,"Office":""}\n',
                encoding="utf-8",
            )

            employees = read_employees(jsonl_path)

        self.assertEqual(employees[0].extra_fields, {})
        self.assertIsNone(employees[0].first_name)

    def test_new_column_type_inference_uses_safe_fallbacks(self) -> None:
        self.assertEqual(infer_postgres_type(["9001", "9002"]), "BIGINT")
        self.assertEqual(infer_postgres_type(["00123", "00456"]), "TEXT")
        self.assertEqual(infer_postgres_type(["9001.0", "9002.0"]), "BIGINT")
        self.assertEqual(infer_postgres_type(["88000.50", "92000.00"]), "NUMERIC")
        self.assertEqual(infer_postgres_type(["Bangalore", "Chennai"]), "TEXT")
        self.assertEqual(infer_postgres_type(["true", "false"]), "BOOLEAN")
        self.assertEqual(infer_postgres_type(["2026-12-27"]), "DATE")
        self.assertEqual(
            infer_postgres_type(["2026-12-27T09:00:00+00:00"]),
            "TIMESTAMPTZ",
        )
        self.assertEqual(coerce_extra_value("9001.0", "bigint", "int8", "office_code"), 9001)

    def test_new_csv_column_is_added_and_inserted(self) -> None:
        contents = (
            "EmployeeId,FirstName,LastName,Department,Salary,UpdatedDate,IsActive,Location\n"
            "9001,Asha,Patel,Engineering,88000.00,2026-12-27T09:00:00+00:00,A,Bangalore\n"
        )
        with tempfile.TemporaryDirectory() as temporary_directory:
            csv_path = Path(temporary_directory) / "hr_employee_changes.csv"
            csv_path.write_text(contents, encoding="utf-8")
            connection = MagicMock()
            cursor = connection.cursor.return_value.__enter__.return_value
            cursor.rowcount = 1
            cursor.fetchall.side_effect = [
                [],
                [(9001, "Asha", "Patel", "Engineering", Decimal("88000.00"),
                  datetime.fromisoformat("2026-12-27T09:00:00+00:00"),
                  datetime.fromisoformat("2026-12-27T10:00:00+00:00"), "Bangalore")],
            ]
            cursor.description = [
                SimpleNamespace(name="employee_id"),
                SimpleNamespace(name="first_name"),
                SimpleNamespace(name="last_name"),
                SimpleNamespace(name="department"),
                SimpleNamespace(name="salary"),
                SimpleNamespace(name="updated_date"),
                SimpleNamespace(name="updated_at"),
                SimpleNamespace(name="location"),
            ]
            output = StringIO()

            with patch("ingest.create_schema_and_table"), redirect_stdout(output):
                load_employees(csv_path, connection)

        calls = cursor.execute.call_args_list
        ddl_call = next(
            call for call in calls
            if hasattr(call.args[0], "as_string")
            and "ALTER TABLE" in call.args[0].as_string(None)
        )
        insert_call = next(
            call for call in calls
            if hasattr(call.args[0], "as_string")
            and "ON CONFLICT (employee_id)" in call.args[0].as_string(None)
        )
        self.assertEqual(
            ddl_call.args[0].as_string(None),
            'ALTER TABLE "de_interview"."employees" ADD COLUMN IF NOT EXISTS "location" TEXT',
        )
        self.assertEqual(
            insert_call.args[1],
            (
                9001,
                "Asha",
                "Patel",
                "Engineering",
                Decimal("88000.00"),
                datetime.fromisoformat("2026-12-27T09:00:00+00:00"),
                "Bangalore",
            ),
        )
        self.assertIn("updated_at", insert_call.args[0].as_string(None))
        self.assertIn("CURRENT_TIMESTAMP", insert_call.args[0].as_string(None))
        self.assertIn("Bangalore", output.getvalue())

    def test_partial_update_can_write_a_new_extra_column(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            jsonl_path = Path(temporary_directory) / "finance_updates.jsonl"
            jsonl_path.write_text(
                '{"EmployeeId":42,"IsActive":"A","WorkLocation":"Chennai"}\n',
                encoding="utf-8",
            )
            connection = MagicMock()
            cursor = connection.cursor.return_value.__enter__.return_value
            cursor.rowcount = 1
            cursor.fetchall.side_effect = [[], []]
            cursor.description = None

            with patch("ingest.create_schema_and_table"), redirect_stdout(StringIO()):
                load_employees(jsonl_path, connection)

        update_call = next(
            call for call in cursor.execute.call_args_list
            if hasattr(call.args[0], "as_string")
            and call.args[0].as_string(None).startswith("UPDATE")
        )
        self.assertEqual(
            update_call.args[0].as_string(None),
            'UPDATE "de_interview"."employees" AS target SET ("work_location") = (%s), '
            'updated_at = CURRENT_TIMESTAMP '
            'WHERE target.employee_id = %s AND (target."work_location") IS DISTINCT FROM (%s)',
        )
        self.assertEqual(update_call.args[1], ("Chennai", 42, "Chennai"))

    def test_omitting_an_existing_extra_column_does_not_drop_or_update_it(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            csv_path = Path(temporary_directory) / "hr_employee_changes.csv"
            csv_path.write_text(
                "EmployeeId,FirstName,LastName,Department,Salary,UpdatedDate,IsActive\n"
                "42,Ada,Lovelace,Engineering,95000.00,2026-12-21T09:00:00+00:00,A\n",
                encoding="utf-8",
            )
            connection = MagicMock()
            cursor = connection.cursor.return_value.__enter__.return_value
            cursor.rowcount = 1
            cursor.fetchall.side_effect = [
                [("location", "text", "text")],
                [],
            ]
            cursor.description = None

            with patch("ingest.create_schema_and_table"), redirect_stdout(StringIO()):
                load_employees(csv_path, connection)

        statements = [
            call.args[0].as_string(None) if hasattr(call.args[0], "as_string") else call.args[0]
            for call in cursor.execute.call_args_list
        ]
        self.assertFalse(any(statement.startswith("ALTER TABLE") for statement in statements))
        self.assertFalse(any(statement.startswith("DROP COLUMN") for statement in statements))
        merge_statement = next(statement for statement in statements if statement == MERGE_SQL)
        self.assertNotIn("location", merge_statement)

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
                '"UpdatedDate":"2026-12-21T09:00:00+00:00","IsActive":"A"}\n'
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
        self.assertEqual(output.getvalue().count("====================="), 1)
        calls = cursor.execute.call_args_list
        delete_call = next(call for call in calls if call.args[0] == DELETE_SQL)
        merge_call = next(call for call in calls if call.args[0] == MERGE_SQL)
        partial_update_call = next(
            call for call in calls
            if isinstance(call.args[0], str) and call.args[0].startswith("UPDATE")
        )
        self.assertEqual(delete_call.args, (DELETE_SQL, (42,)))
        self.assertEqual(
            merge_call.args[1],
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
            partial_update_call.args,
            (
                "UPDATE de_interview.employees SET (salary) = (%s), "
                "updated_at = CURRENT_TIMESTAMP "
                "WHERE employee_id = %s AND (salary) IS DISTINCT FROM (%s)",
                (Decimal("96000.00"), 44, Decimal("96000.00")),
            ),
        )
        self.assertIn("updated_at = CURRENT_TIMESTAMP", MERGE_SQL)

    def test_load_uses_supplied_persistent_connection_without_closing_it(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            jsonl_path = Path(temporary_directory) / "employees.jsonl"
            jsonl_path.write_text(
                '{"EmployeeId":43,"FirstName":"Ada","LastName":"Lovelace",'
                '"Department":"Engineering","Salary":95000.00,'
                '"UpdatedDate":"2026-12-21T09:00:00+00:00","IsActive":"A"}\n',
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
        self.assertEqual(output.getvalue().count("====================="), 1)
        self.assertIn(
            (EMPLOYEE_EXISTS_SQL, (99,)),
            [call.args for call in cursor.execute.call_args_list],
        )

    def test_ingestion_prints_separator_when_loading_fails(self) -> None:
        output = StringIO()

        with patch("ingest.read_employees", side_effect=ValueError("invalid input")), redirect_stdout(output):
            with self.assertRaisesRegex(ValueError, "invalid input"):
                load_employees(Path("employees.csv"))

        self.assertEqual(output.getvalue(), "=====================\n")

    def test_csv_rejects_missing_required_columns(self) -> None:
        contents = "EmployeeId,FirstName\n42,Ada\n"
        with tempfile.TemporaryDirectory() as temporary_directory:
            csv_path = Path(temporary_directory) / "employees.csv"
            csv_path.write_text(contents, encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "missing required columns"):
                read_employees(csv_path)


if __name__ == "__main__":
    unittest.main()
