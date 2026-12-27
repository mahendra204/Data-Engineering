import argparse
import csv
import json
import sys
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

import psycopg

from db import TABLE_NAME, create_schema_and_table, get_connection


@dataclass(frozen=True)
class EmployeeRecord:
    employee_id: int
    is_active: str
    first_name: str | None = None
    last_name: str | None = None
    department: str | None = None
    salary: Decimal | None = None
    updated_at: datetime | None = None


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

DELETE_SQL = f"DELETE FROM {TABLE_NAME} WHERE employee_id = %s"

EMPLOYEE_FIELDS = (
    ("first_name", "first_name"),
    ("last_name", "last_name"),
    ("department", "department"),
    ("salary", "salary"),
    ("updated_at", "updated_at"),
)

EMPLOYEE_EXISTS_SQL = f"SELECT EXISTS (SELECT 1 FROM {TABLE_NAME} WHERE employee_id = %s)"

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
    "isactive": "IsActive",
    "is_active": "IsActive",
}
REQUIRED_FIELDS = {"EmployeeId", "IsActive"}


def parse_employee(
    record: dict[str, object],
    line_number: int,
    source_format: str,
) -> EmployeeRecord:
    try:
        employee_id = int(record["EmployeeId"])
        is_active = str(record["IsActive"]).strip().upper()
        if is_active not in {"A", "D"}:
            raise ValueError("IsActive must be A (active) or D (delete).")
        if is_active == "D":
            if employee_id <= 0:
                raise ValueError("Employee ID must be positive.")
            return EmployeeRecord(employee_id=employee_id, is_active=is_active)

        first_name = _parse_text_field(record, "FirstName")
        last_name = _parse_text_field(record, "LastName")
        department = _parse_text_field(record, "Department")
        salary = Decimal(str(record["Salary"])) if "Salary" in record else None
        updated_at = (
            datetime.fromisoformat(str(record["UpdatedAt"]).replace("Z", "+00:00"))
            if "UpdatedAt" in record
            else None
        )
    except (KeyError, TypeError, ValueError, InvalidOperation) as exc:
        raise ValueError(f"Invalid employee record on {source_format} line {line_number}: {record}") from exc

    if employee_id <= 0:
        raise ValueError(f"Employee ID must be positive on {source_format} line {line_number}.")
    if salary is not None and (not salary.is_finite() or salary < 0):
        raise ValueError(f"Salary must be a finite, non-negative number on {source_format} line {line_number}.")
    if updated_at is not None and (updated_at.tzinfo is None or updated_at.utcoffset() is None):
        raise ValueError(f"UpdatedAt must include a timezone offset on {source_format} line {line_number}.")
    if all(value is None for value in (first_name, last_name, department, salary, updated_at)):
        raise ValueError(f"Active employee record has no fields to update on {source_format} line {line_number}.")

    return EmployeeRecord(
        employee_id=employee_id,
        is_active=is_active,
        first_name=first_name,
        last_name=last_name,
        department=department,
        salary=salary,
        updated_at=updated_at,
    )


def _parse_text_field(record: dict[str, object], field: str) -> str | None:
    if field not in record:
        return None
    value = record[field]
    if value is None:
        raise ValueError(f"{field} cannot be null.")
    text = str(value).strip()
    if not text:
        raise ValueError(f"{field} cannot be empty.")
    return text


def read_jsonl_employees(file_path: Path) -> list[EmployeeRecord]:
    employees: list[EmployeeRecord] = []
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


def read_csv_employees(file_path: Path) -> list[EmployeeRecord]:
    employees: list[EmployeeRecord] = []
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
                record: dict[str, object] = {}
                for header, employee_field in header_mapping.items():
                    value = row.get(header)
                    if value is not None and value.strip():
                        record[employee_field] = value
                employees.append(parse_employee(record, line_number, "CSV"))
        except csv.Error as exc:
            raise ValueError(f"Invalid CSV data: {exc}") from exc

    if not employees:
        raise ValueError("Input file contains no employee records.")
    return employees


def read_employees(file_path: Path) -> list[EmployeeRecord]:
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


def _apply_employees(
    employees: list[EmployeeRecord],
    connection: psycopg.Connection,
) -> tuple[int, int, int, list[tuple[int, str, str, str, Decimal, datetime]]]:
    inserted_or_updated = 0
    deleted = 0
    skipped_unknown = 0

    with connection.cursor() as cursor:
        create_schema_and_table(connection)
        for employee in employees:
            if employee.is_active == "D":
                cursor.execute(DELETE_SQL, (employee.employee_id,))
                deleted += cursor.rowcount
            else:
                fields = [
                    (attribute, column, getattr(employee, attribute))
                    for attribute, column in EMPLOYEE_FIELDS
                    if getattr(employee, attribute) is not None
                ]
                if len(fields) == len(EMPLOYEE_FIELDS):
                    cursor.execute(
                        MERGE_SQL,
                        (
                            employee.employee_id,
                            employee.first_name,
                            employee.last_name,
                            employee.department,
                            employee.salary,
                            employee.updated_at,
                        ),
                    )
                    inserted_or_updated += cursor.rowcount
                else:
                    columns = ", ".join(column for _, column, _ in fields)
                    placeholders = ", ".join("%s" for _ in fields)
                    distinct_columns = ", ".join(column for _, column, _ in fields)
                    sql = (
                        f"UPDATE {TABLE_NAME} SET ({columns}) = ({placeholders}) "
                        f"WHERE employee_id = %s "
                        f"AND ({distinct_columns}) IS DISTINCT FROM ({placeholders})"
                    )
                    values = tuple(value for _, _, value in fields)
                    cursor.execute(sql, values + (employee.employee_id,) + values)
                    if cursor.rowcount:
                        inserted_or_updated += cursor.rowcount
                    else:
                        cursor.execute(EMPLOYEE_EXISTS_SQL, (employee.employee_id,))
                        if not cursor.fetchone()[0]:
                            skipped_unknown += 1
        cursor.execute(SELECT_SQL)
        results = cursor.fetchall()

    return inserted_or_updated, deleted, skipped_unknown, results


def load_employees(file_path: Path, connection: psycopg.Connection | None = None) -> None:
    employees = read_employees(file_path)
    if connection is None:
        with get_connection() as active_connection:
            inserted_or_updated, deleted, skipped_unknown, results = _apply_employees(
                employees,
                active_connection,
            )
    else:
        with connection.transaction():
            inserted_or_updated, deleted, skipped_unknown, results = _apply_employees(employees, connection)

    print(f"Input rows: {len(employees)}")
    print(f"Inserted or updated: {inserted_or_updated}")
    print(f"Deleted: {deleted}")
    print(f"Skipped (unknown employee): {skipped_unknown}")
    print(f"Unchanged: {len(employees) - inserted_or_updated - deleted - skipped_unknown}")
    print()
    print("employee_id | first_name | last_name | department | salary | updated_at")
    for employee_id, first_name, last_name, department, salary, updated_at in results:
        print(
            f"{employee_id} | {first_name} | {last_name} | {department} | "
            f"{salary:.2f} | {updated_at.isoformat()}"
        )


def main() -> int:
    parser = argparse.ArgumentParser(description="Ingest one employee CSV or JSONL file into PostgreSQL.")
    parser.add_argument("input_file", type=Path, help="Path to the employee .csv or .jsonl input file.")
    args = parser.parse_args()
    try:
        load_employees(args.input_file)
    except (OSError, ValueError, psycopg.Error) as exc:
        print(f"Employee ingestion failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
