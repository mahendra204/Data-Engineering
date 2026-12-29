import os

import psycopg

SCHEMA_NAME = "de_interview"
TABLE_NAME = f"{SCHEMA_NAME}.employees"

CREATE_EMPLOYEES_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
    employee_id INTEGER PRIMARY KEY,
    first_name TEXT NOT NULL,
    last_name TEXT NOT NULL,
    department TEXT NOT NULL,
    salary NUMERIC(12, 2) NOT NULL CHECK (salary >= 0),
    updated_date TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
)
"""


def get_connection() -> psycopg.Connection:
    user = os.getenv("PGUSER")
    if not user:
        raise ValueError("Set PGUSER before connecting to PostgreSQL.")

    return psycopg.connect(
        host=os.getenv("PGHOST", "127.0.0.1"),
        port=int(os.getenv("PGPORT", "5433")),
        dbname=os.getenv("PGDATABASE", "meanlifestudies"),
        user=user,
        password=os.getenv("PGPASSWORD"),
    )


def create_schema_and_table(connection: psycopg.Connection) -> None:
    connection.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_NAME}")
    connection.execute(CREATE_EMPLOYEES_TABLE_SQL)
    has_updated_date = connection.execute(
        "SELECT EXISTS ("
        "SELECT 1 FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s AND column_name = %s"
        ")",
        (SCHEMA_NAME, "employees", "updated_date"),
    ).fetchone()[0]
    if not has_updated_date:
        connection.execute(f"ALTER TABLE {TABLE_NAME} ADD COLUMN updated_date TIMESTAMPTZ")
        connection.execute(f"UPDATE {TABLE_NAME} SET updated_date = updated_at")
        connection.execute(
            f"ALTER TABLE {TABLE_NAME} ALTER COLUMN updated_date SET NOT NULL"
        )
        connection.execute(f"UPDATE {TABLE_NAME} SET updated_at = CURRENT_TIMESTAMP")
    connection.execute(
        f"ALTER TABLE {TABLE_NAME} ALTER COLUMN updated_at SET DEFAULT CURRENT_TIMESTAMP"
    )
