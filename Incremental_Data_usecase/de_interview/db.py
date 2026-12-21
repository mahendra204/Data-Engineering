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
    updated_at TIMESTAMPTZ NOT NULL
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
