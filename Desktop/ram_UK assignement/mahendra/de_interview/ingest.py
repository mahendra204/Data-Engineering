import argparse
import csv
import json
import re
import sys
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from db import SCHEMA_NAME, TABLE_NAME, create_schema_and_table, get_connection


@dataclass(frozen=True)
class EmployeeRecord:
    employee_id: int
    is_active: str
    first_name: str | None = None
    last_name: str | None = None
    department: str | None = None
    salary: Decimal | None = None
    updated_date: datetime | None = None
    extra_fields: dict[str, object] = field(default_factory=dict)


MERGE_SQL = f"""
MERGE INTO {TABLE_NAME} AS target
USING (VALUES (%s, %s, %s, %s, %s, %s)) AS source (
    employee_id, first_name, last_name, department, salary, updated_date
)
ON target.employee_id = source.employee_id
WHEN MATCHED AND (
    target.first_name, target.last_name, target.department, target.salary, target.updated_date
) IS DISTINCT FROM (
    source.first_name, source.last_name, source.department, source.salary, source.updated_date
) THEN UPDATE SET
    first_name = source.first_name,
    last_name = source.last_name,
    department = source.department,
    salary = source.salary,
    updated_date = source.updated_date,
    updated_at = CURRENT_TIMESTAMP
WHEN NOT MATCHED THEN INSERT (
    employee_id, first_name, last_name, department, salary, updated_date, updated_at
) VALUES (
    source.employee_id, source.first_name, source.last_name, source.department, source.salary,
    source.updated_date, CURRENT_TIMESTAMP
)
"""

DELETE_SQL = f"DELETE FROM {TABLE_NAME} WHERE employee_id = %s"

EMPLOYEE_FIELDS = (
    ("first_name", "first_name"),
    ("last_name", "last_name"),
    ("department", "department"),
    ("salary", "salary"),
    ("updated_date", "updated_date"),
)

EMPLOYEE_EXISTS_SQL = f"SELECT EXISTS (SELECT 1 FROM {TABLE_NAME} WHERE employee_id = %s)"

SELECT_SQL = f"""
SELECT *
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
    "updateddate": "UpdatedDate",
    "updated_date": "UpdatedDate",
    "updatedat": "UpdatedDate",
    "updated_at": "UpdatedDate",
    "isactive": "IsActive",
    "is_active": "IsActive",
}
REQUIRED_FIELDS = {"EmployeeId", "IsActive"}
EMPLOYEE_COLUMN_NAMES = {column for _, column in EMPLOYEE_FIELDS} | {"employee_id", "updated_at"}
TABLE_IDENTIFIER = sql.Identifier(SCHEMA_NAME, "employees")

INFERRED_COLUMN_METADATA = {
    "BIGINT": ("bigint", "int8"),
    "NUMERIC": ("numeric", "numeric"),
    "BOOLEAN": ("boolean", "bool"),
    "DATE": ("date", "date"),
    "TIMESTAMP": ("timestamp without time zone", "timestamp"),
    "TIMESTAMPTZ": ("timestamp with time zone", "timestamptz"),
    "JSONB": ("jsonb", "jsonb"),
    "TEXT": ("text", "text"),
}


def normalize_header(name: str) -> str:
    separated = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name.strip())
    return re.sub(r"[^A-Za-z0-9]+", "_", separated).strip("_").casefold()


def normalize_extra_column_name(name: str) -> str:
    column = normalize_header(name)
    if not column:
        raise ValueError(f"Column name cannot be normalized: {name!r}")
    if column in EMPLOYEE_COLUMN_NAMES:
        raise ValueError(f"Extra field {name!r} conflicts with an employee column.")
    if len(column) > 63:
        raise ValueError(f"Column name is longer than PostgreSQL's 63-character limit: {name!r}")
    return column


def infer_postgres_type(values: list[object]) -> str:
    values = [
        value for value in values
        if value is not None and not (isinstance(value, str) and not value.strip())
    ]
    if not values:
        return "TEXT"

    if all(isinstance(value, bool) or (
        isinstance(value, str) and value.strip().casefold() in {"true", "false"}
    ) for value in values):
        return "BOOLEAN"

    if all(
        _is_finite_numeric(value) or _is_numeric_string(value)
        for value in values
    ):
        decimals = [Decimal(str(value)) for value in values]
        if all(value == value.to_integral_value() for value in decimals):
            integers = [int(value) for value in decimals]
            if all(-(2**63) <= value < 2**63 for value in integers):
                return "BIGINT"
        return "NUMERIC"

    if all(isinstance(value, (dict, list)) for value in values):
        return "JSONB"

    if all(_is_date_string(value) for value in values):
        return "DATE"

    datetimes = [_parse_datetime_value(value) for value in values]
    if all(value is not None for value in datetimes):
        aware = [value.tzinfo is not None and value.utcoffset() is not None for value in datetimes]
        if all(aware):
            return "TIMESTAMPTZ"
        if not any(aware):
            return "TIMESTAMP"

    return "TEXT"


def _is_finite_numeric(value: object) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        return False
    return Decimal(str(value)).is_finite()


def _is_numeric_string(value: object) -> bool:
    if not isinstance(value, str):
        return False
    text = value.strip()
    try:
        parsed = Decimal(text)
    except InvalidOperation:
        return False
    if not parsed.is_finite():
        return False
    integer_part = re.split(r"[.eE]", text.lstrip("+-"), maxsplit=1)[0]
    return not (len(integer_part) > 1 and integer_part.startswith("0"))


def _is_date_string(value: object) -> bool:
    if isinstance(value, date) and not isinstance(value, datetime):
        return True
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value.strip()):
        return False
    try:
        date.fromisoformat(value.strip())
    except ValueError:
        return False
    return True


def _parse_datetime_value(value: object) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str) or _is_date_string(value):
        return None
    try:
        return datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None


def _stringify_extra_value(value: object) -> str:
    if isinstance(value, (dict, list)):
        return json.dumps(value, separators=(",", ":"), ensure_ascii=False)
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value).strip() if isinstance(value, str) else str(value)


def coerce_extra_value(value: object, data_type: str, udt_name: str, column: str) -> object:
    if value is None or (isinstance(value, str) and not value.strip()):
        return None

    type_name = data_type.casefold()
    try:
        if udt_name == "jsonb":
            return Jsonb(value)
        if type_name in {"text", "character varying", "character", "name"}:
            return _stringify_extra_value(value)
        if type_name in {"smallint", "integer", "bigint"}:
            parsed_integer = Decimal(str(value))
            if not parsed_integer.is_finite() or parsed_integer != parsed_integer.to_integral_value():
                raise ValueError("expected an integer")
            return int(parsed_integer)
        if type_name in {"numeric", "decimal", "real", "double precision"}:
            parsed_number = Decimal(str(value))
            if not parsed_number.is_finite():
                raise ValueError("number must be finite")
            return parsed_number
        if type_name == "boolean":
            if isinstance(value, bool):
                return value
            text = str(value).strip().casefold()
            if text not in {"true", "false"}:
                raise ValueError("expected true or false")
            return text == "true"
        if type_name == "date":
            if isinstance(value, datetime):
                return value.date()
            return date.fromisoformat(str(value).strip())
        if type_name in {"timestamp with time zone", "timestamp without time zone"}:
            parsed_datetime = _parse_datetime_value(value)
            if parsed_datetime is None:
                raise ValueError("expected an ISO date/time")
            has_timezone = parsed_datetime.tzinfo is not None and parsed_datetime.utcoffset() is not None
            if type_name == "timestamp with time zone" and not has_timezone:
                raise ValueError("expected a time-zone offset")
            if type_name == "timestamp without time zone" and has_timezone:
                raise ValueError("time-zone offsets are not accepted by this column")
            return parsed_datetime
        return value
    except (InvalidOperation, OverflowError, TypeError, ValueError) as exc:
        raise ValueError(
            f"Value {value!r} is incompatible with PostgreSQL column {column!r} ({data_type})."
        ) from exc


def parse_employee(
    record: dict[str, object],
    line_number: int,
    source_format: str,
) -> EmployeeRecord:
    employee_fields: dict[str, object] = {}
    extra_fields: dict[str, object] = {}

    for field_name, value in record.items():
        normalized_header = normalize_header(field_name)
        employee_field = CSV_HEADERS.get(normalized_header)
        if employee_field is not None:
            if employee_field in employee_fields:
                raise ValueError(f"Multiple input fields map to {employee_field}.")
            employee_fields[employee_field] = value
            continue

        column_name = normalize_extra_column_name(field_name)
        if column_name in extra_fields:
            raise ValueError(f"Multiple input fields map to {column_name}.")
        if value is None or (isinstance(value, str) and not value.strip()):
            continue
        extra_fields[column_name] = value.strip() if isinstance(value, str) else value

    try:
        employee_id = int(employee_fields["EmployeeId"])
        is_active = str(employee_fields["IsActive"]).strip().upper()
        if is_active not in {"A", "D"}:
            raise ValueError("IsActive must be A (active) or D (delete).")
        if is_active == "D":
            if employee_id <= 0:
                raise ValueError("Employee ID must be positive.")
            return EmployeeRecord(employee_id=employee_id, is_active=is_active)

        first_name = _parse_text_field(employee_fields, "FirstName")
        last_name = _parse_text_field(employee_fields, "LastName")
        department = _parse_text_field(employee_fields, "Department")
        salary_value = employee_fields.get("Salary")
        salary = Decimal(str(salary_value)) if _is_supplied(salary_value) else None
        updated_date_value = employee_fields.get("UpdatedDate")
        updated_date = (
            datetime.fromisoformat(str(updated_date_value).replace("Z", "+00:00"))
            if _is_supplied(updated_date_value)
            else None
        )
    except (KeyError, TypeError, ValueError, InvalidOperation) as exc:
        raise ValueError(f"Invalid employee record on {source_format} line {line_number}: {record}") from exc

    if employee_id <= 0:
        raise ValueError(f"Employee ID must be positive on {source_format} line {line_number}.")
    if salary is not None and (not salary.is_finite() or salary < 0):
        raise ValueError(f"Salary must be a finite, non-negative number on {source_format} line {line_number}.")
    if updated_date is not None and (updated_date.tzinfo is None or updated_date.utcoffset() is None):
        raise ValueError(f"UpdatedDate must include a timezone offset on {source_format} line {line_number}.")
    if all(value is None for value in (first_name, last_name, department, salary, updated_date)) and not extra_fields:
        raise ValueError(f"Active employee record has no fields to update on {source_format} line {line_number}.")

    return EmployeeRecord(
        employee_id=employee_id,
        is_active=is_active,
        first_name=first_name,
        last_name=last_name,
        department=department,
        salary=salary,
        updated_date=updated_date,
        extra_fields=extra_fields,
    )


def _parse_text_field(record: dict[str, object], field: str) -> str | None:
    value = record.get(field)
    if not _is_supplied(value):
        return None
    text = str(value).strip()
    return text


def _is_supplied(value: object) -> bool:
    return value is not None and not (isinstance(value, str) and not value.strip())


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
            normalized_header = normalize_header(header)
            employee_field = CSV_HEADERS.get(normalized_header)
            if employee_field is None:
                employee_field = normalize_extra_column_name(header)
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


def ensure_extra_columns(
    cursor: psycopg.Cursor,
    employees: list[EmployeeRecord],
) -> dict[str, tuple[str, str]]:
    cursor.execute(
        """
        SELECT column_name, data_type, udt_name
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        """,
        (SCHEMA_NAME, "employees"),
    )
    column_types = {
        column_name: (data_type, udt_name)
        for column_name, data_type, udt_name in cursor.fetchall()
    }

    values_by_column: dict[str, list[object]] = {}
    for employee in employees:
        for column, value in employee.extra_fields.items():
            values_by_column.setdefault(column, []).append(value)

    for column in sorted(values_by_column):
        if column in column_types:
            continue
        postgres_type = infer_postgres_type(values_by_column[column])
        cursor.execute(
            sql.SQL("ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} {}").format(
                TABLE_IDENTIFIER,
                sql.Identifier(column),
                sql.SQL(postgres_type),
            )
        )
        column_types[column] = INFERRED_COLUMN_METADATA[postgres_type]

    return column_types


def _execute_dynamic_upsert(
    cursor: psycopg.Cursor,
    employee_id: int,
    fields: list[tuple[str, object]],
) -> None:
    columns = [column for column, _ in fields]
    identifiers = ["employee_id", *columns]
    assignments = sql.SQL(", ").join(
        sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(column), sql.Identifier(column))
        for column in columns
    )
    assignments += sql.SQL(", updated_at = CURRENT_TIMESTAMP")
    target_values = sql.SQL(", ").join(
        sql.SQL("target.{}").format(sql.Identifier(column)) for column in columns
    )
    excluded_values = sql.SQL(", ").join(
        sql.SQL("EXCLUDED.{}").format(sql.Identifier(column)) for column in columns
    )
    value_expressions = [sql.Placeholder() for _ in identifiers]
    value_expressions.append(sql.SQL("CURRENT_TIMESTAMP"))
    statement = sql.SQL(
        "INSERT INTO {} AS target ({}) VALUES ({}) "
        "ON CONFLICT (employee_id) DO UPDATE SET {} "
        "WHERE ({}) IS DISTINCT FROM ({})"
    ).format(
        TABLE_IDENTIFIER,
        sql.SQL(", ").join(
            [*(sql.Identifier(column) for column in identifiers), sql.Identifier("updated_at")]
        ),
        sql.SQL(", ").join(value_expressions),
        assignments,
        target_values,
        excluded_values,
    )
    cursor.execute(statement, (employee_id, *(value for _, value in fields)))


def _execute_dynamic_update(
    cursor: psycopg.Cursor,
    employee_id: int,
    fields: list[tuple[str, object]],
) -> None:
    columns = [column for column, _ in fields]
    identifiers = sql.SQL(", ").join(sql.Identifier(column) for column in columns)
    placeholders = sql.SQL(", ").join(sql.Placeholder() for _ in columns)
    target_values = sql.SQL(", ").join(
        sql.SQL("target.{}").format(sql.Identifier(column)) for column in columns
    )
    statement = sql.SQL(
        "UPDATE {} AS target SET ({}) = ({}), updated_at = CURRENT_TIMESTAMP "
        "WHERE target.employee_id = %s AND ({}) IS DISTINCT FROM ({})"
    ).format(
        TABLE_IDENTIFIER,
        identifiers,
        placeholders,
        target_values,
        placeholders,
    )
    values = tuple(value for _, value in fields)
    cursor.execute(statement, values + (employee_id,) + values)


def _apply_employees(
    employees: list[EmployeeRecord],
    connection: psycopg.Connection,
) -> tuple[int, int, int, list[str], list[tuple[object, ...]]]:
    inserted_or_updated = 0
    deleted = 0
    skipped_unknown = 0

    with connection.cursor() as cursor:
        create_schema_and_table(connection)
        column_types = ensure_extra_columns(cursor, employees)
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
                extra_fields = [
                    (
                        column,
                        coerce_extra_value(value, *column_types[column], column),
                    )
                    for column, value in employee.extra_fields.items()
                ]
                fields.extend((column, column, value) for column, value in extra_fields)
                complete_employee = len(
                    [field for field in fields if field[1] in EMPLOYEE_COLUMN_NAMES]
                ) == len(EMPLOYEE_FIELDS)

                if complete_employee and not extra_fields:
                    cursor.execute(
                        MERGE_SQL,
                        (
                            employee.employee_id,
                            employee.first_name,
                            employee.last_name,
                            employee.department,
                            employee.salary,
                            employee.updated_date,
                        ),
                    )
                    inserted_or_updated += cursor.rowcount
                elif complete_employee:
                    _execute_dynamic_upsert(
                        cursor,
                        employee.employee_id,
                        [(column, value) for _, column, value in fields],
                    )
                    inserted_or_updated += cursor.rowcount
                else:
                    if extra_fields:
                        _execute_dynamic_update(
                            cursor,
                            employee.employee_id,
                            [(column, value) for _, column, value in fields],
                        )
                    else:
                        columns = ", ".join(column for _, column, _ in fields)
                        placeholders = ", ".join("%s" for _ in fields)
                        distinct_columns = ", ".join(column for _, column, _ in fields)
                        statement = (
                            f"UPDATE {TABLE_NAME} SET ({columns}) = ({placeholders}), "
                            "updated_at = CURRENT_TIMESTAMP "
                            f"WHERE employee_id = %s "
                            f"AND ({distinct_columns}) IS DISTINCT FROM ({placeholders})"
                        )
                        values = tuple(value for _, _, value in fields)
                        cursor.execute(statement, values + (employee.employee_id,) + values)
                    if cursor.rowcount:
                        inserted_or_updated += cursor.rowcount
                    else:
                        cursor.execute(EMPLOYEE_EXISTS_SQL, (employee.employee_id,))
                        if not cursor.fetchone()[0]:
                            skipped_unknown += 1
        cursor.execute(SELECT_SQL)
        results = cursor.fetchall()
        description = cursor.description
        column_names = [column.name for column in description] if description else []

    return inserted_or_updated, deleted, skipped_unknown, column_names, results


def load_employees(file_path: Path, connection: psycopg.Connection | None = None) -> None:
    try:
        employees = read_employees(file_path)
        if connection is None:
            with get_connection() as active_connection:
                inserted_or_updated, deleted, skipped_unknown, column_names, results = _apply_employees(
                    employees,
                    active_connection,
                )
        else:
            with connection.transaction():
                inserted_or_updated, deleted, skipped_unknown, column_names, results = _apply_employees(
                    employees,
                    connection,
                )

        print(f"Input rows: {len(employees)}")
        print(f"Inserted or updated: {inserted_or_updated}")
        print(f"Deleted: {deleted}")
        print(f"Skipped (unknown employee): {skipped_unknown}")
        print(f"Unchanged: {len(employees) - inserted_or_updated - deleted - skipped_unknown}")
        print()
        print(" | ".join(column_names))
        for row in results:
            print(" | ".join(value.isoformat() if isinstance(value, (date, datetime)) else str(value) for value in row))
    finally:
        print("=====================", flush=True)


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
