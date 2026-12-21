import csv
import json
import sys
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

import psycopg

from db import TABLE_NAME, create_schema_and_table, get_connection

MERGE_SQL = f"""
MERGE INTO {TABLE_NAME} AS target
USING (VALUES (%s, %s, %s, %s, %s, %s)) AS source (
    employee_id, first_name, last_name, department, salary, updated_at
)
ON target.employee_id = source.employee_id
WHEN MATCHED AND (
    target.first_name, target.last_name, target.department, target.salary, target.updated_at
) IS DISTINCT FROM (
    source.first_name, source.last_name, source.department, source.salary, source.updated_at
) THEN UPDATE SET
    first_name = source.first_name,
    last_name = source.last_name,
    department = source.department,
    salary = source.salary,
    updated_at = source.updated_at
WHEN NOT MATCHED THEN INSERT (
    employee_id, first_name, last_name, department, salary, updated_at
) VALUES (
    source.employee_id, source.first_name, source.last_name, source.department, source.salary, source.updated_at
)
"""

SELECT_SQL = f"""
SELECT employee_id, first_name, last_name, department, salary, updated_at
FROM {TABLE_NAME}
ORDER BY employee_id
"""

CSV_HEADERS = {
    "employeeid": "EmployeeId",
    "employee_id": "EmployeeId",
    "firstname": "FirstName",
    "first_name": "FirstName",
    "lastname": "LastName",
    "last_name": "LastName",
    "department": "Department",
    "salary": "Salary",
    "updatedat": "UpdatedAt",
    "updated_at": "UpdatedAt",
}
REQUIRED_FIELDS = {"EmployeeId", "FirstName", "LastName", "Department", "Salary", "UpdatedAt"}


def parse_employee(
    record: dict[str, object],
    line_number: int,
    source_format: str,
) -> tuple[int, str, str, str, Decimal, datetime]:
    try:
        employee_id = int(record["EmployeeId"])
        text_values = (record["FirstName"], record["LastName"], record["Department"])
        if any(value is None for value in text_values):
            raise ValueError("Employee names and department cannot be null.")
        first_name, last_name, department = (str(value).strip() for value in text_values)
        salary = Decimal(str(record["Salary"]))
        updated_at = datetime.fromisoformat(str(record["UpdatedAt"]).replace("Z", "+00:00"))
    except (KeyError, TypeError, ValueError, InvalidOperation) as exc:
        raise ValueError(f"Invalid employee record on {source_format} line {line_number}: {record}") from exc

    if employee_id <= 0 or not first_name or not last_name or not department:
        raise ValueError(
            f"Employee ID must be positive and names/department non-empty on {source_format} line {line_number}."
        )
    if not salary.is_finite() or salary < 0:
        raise ValueError(f"Salary must be a finite, non-negative number on {source_format} line {line_number}.")
    if updated_at.tzinfo is None or updated_at.utcoffset() is None:
        raise ValueError(f"UpdatedAt must include a timezone offset on {source_format} line {line_number}.")

    return employee_id, first_name, last_name, department, salary, updated_at


def read_jsonl_employees(file_path: Path) -> list[tuple[int, str, str, str, Decimal, datetime]]:
    employees: list[tuple[int, str, str, str, Decimal, datetime]] = []
    with file_path.open(encoding="utf-8-sig") as source:
        for line_number, line in enumerate(source, start=1):
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Invalid JSON on line {line_number}: {exc.msg}") from exc
            if not isinstance(record, dict):
                raise ValueError(f"Expected a JSON object on line {line_number}.")
            employees.append(parse_employee(record, line_number, "JSONL"))

    return employees


def read_csv_employees(file_path: Path) -> list[tuple[int, str, str, str, Decimal, datetime]]:
    employees: list[tuple[int, str, str, str, Decimal, datetime]] = []
    with file_path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        if reader.fieldnames is None:
            raise ValueError("CSV file must include a header row.")

        header_mapping: dict[str, str] = {}
        for header in reader.fieldnames:
            normalized_header = header.strip().casefold().replace(" ", "_")
            employee_field = CSV_HEADERS.get(normalized_header)
            if employee_field is None:
                continue
            if employee_field in header_mapping.values():
                raise ValueError(f"CSV has multiple columns for {employee_field}.")
            header_mapping[header] = employee_field

        missing_fields = REQUIRED_FIELDS.difference(header_mapping.values())
        if missing_fields:
            raise ValueError(f"CSV is missing required columns: {', '.join(sorted(missing_fields))}")

        try:
            for line_number, row in enumerate(reader, start=2):
                if None in row:
                    raise ValueError(f"CSV has extra fields on line {line_number}.")
                if all(value is None or not value.strip() for value in row.values()):
                    continue
                record = {
                    employee_field: row.get(header, "")
                    for header, employee_field in header_mapping.items()
                }
                employees.append(parse_employee(record, line_number, "CSV"))
        except csv.Error as exc:
            raise ValueError(f"Invalid CSV data: {exc}") from exc

    if not employees:
        raise ValueError("Input file contains no employee records.")
    return employees


def read_employees(file_path: Path) -> list[tuple[int, str, str, str, Decimal, datetime]]:
    if not file_path.is_file():
        raise FileNotFoundError(f"Input file not found: {file_path}")
    if file_path.suffix.casefold() == ".jsonl":
        employees = read_jsonl_employees(file_path)
    elif file_path.suffix.casefold() == ".csv":
        employees = read_csv_employees(file_path)
    else:
        raise ValueError(f"Unsupported file type: {file_path.suffix}. Use .jsonl or .csv.")

    if not employees:
        raise ValueError(f"Input file contains no employee records: {file_path}")
    return employees


def load_employees(file_path: Path) -> None:
    employees = read_employees(file_path)
    inserted_or_updated = 0

    with get_connection() as connection:
        with connection.cursor() as cursor:
            create_schema_and_table(connection)
            for employee in employees:
                cursor.execute(MERGE_SQL, employee)
                inserted_or_updated += cursor.rowcount
            cursor.execute(SELECT_SQL)
            results = cursor.fetchall()

    print(f"Input rows: {len(employees)}")
    print(f"Inserted or updated: {inserted_or_updated}")
    print(f"Unchanged: {len(employees) - inserted_or_updated}")
    print()
    print("employee_id | first_name | last_name | department | salary | updated_at")
    for employee_id, first_name, last_name, department, salary, updated_at in results:
        print(
            f"{employee_id} | {first_name} | {last_name} | {department} | "
            f"{salary:.2f} | {updated_at.isoformat()}"
        )


def main() -> int:
    default_input_path = Path(__file__).resolve().parents[2] / "de_interview_sample_inputs" / "employees.jsonl"
    input_path = Path(sys.argv[1]) if len(sys.argv) > 1 else default_input_path
    try:
        load_employees(input_path)
    except (OSError, ValueError, psycopg.Error) as exc:
        print(f"Employee ingestion failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
