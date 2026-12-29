# Incremental Employee Data Ingestion

A local, file-driven data pipeline that reads HR and Finance changes, stages them safely, and applies them to PostgreSQL. The project demonstrates incremental insert, update, and delete behavior using `employee_id` as the stable key.

> This is a fictional learning example from the incremental-ingestion exercise. Employee data is not sourced from real systems.

## Why this project exists

Instead of replacing the entire employee table for every delivery, this pipeline applies only the changes supplied by a feed:

- **Insert**: create an employee when a complete active record arrives
- **Update**: change only fields supplied in a partial active record
- **Delete**: remove an employee only when `IsActive = D`
- **Preserve**: leave omitted or blank fields unchanged
- **Skip**: ignore a partial update for an employee that does not exist

HR may deliver complete employee records, while Finance may deliver salary-only updates. The pipeline also supports new source fields by creating and populating PostgreSQL columns dynamically.

## End-to-end workflow

```mermaid
flowchart TD
    A[Source team creates CSV or JSONL] --> B[Workspace drop folder<br/>staged_files]
    B --> C{Watchdog detects create, change, or move}
    C --> D[Wait for file stability]
    D --> E[Check SHA-256 against delivered hashes]
    E -->|Already processed| F[Ignore duplicate notification]
    E -->|New or changed content| G[Atomically stage copy in source_files]
    G --> H{Parse and validate all records}
    H -->|Validation error| I[Log error and leave database unchanged]
    H -->|Records valid| J[Begin PostgreSQL transaction]
    J --> K{For each employee record}
    K --> L[Complete active record]
    K --> M[Partial active record]
    K --> N[IsActive = D]
    L --> O[Insert or merge by employee_id]
    M --> P[Update supplied fields only]
    N --> Q[Hard delete employee row]
    O --> R{All operations valid?}
    P --> R
    Q --> R
    R -->|Yes| S[Commit and print summary]
    R -->|No| T[Rollback entire file]
    I --> U[Correct and save file again]
    T --> U
    S --> V[Wait for next delivery]
    U --> V
    F --> V
```

![External-file ingestion workflow](./ingestion_workflow.png)

## Components

| Component | Responsibility |
| --- | --- |
| [watch_source_files.py](./watch_source_files.py) | Watches the drop folder, waits for stability, stages files, and starts ingestion |
| [ingest.py](./ingest.py) | Parses CSV/JSONL, validates records, evolves extra columns, and applies changes |
| [db.py](./db.py) | Reads database settings and creates the schema/table |
| [source_files/](./source_files/) | Project-side copy of the latest stable file by file name |
| [test_ingest_formats.py](./test_ingest_formats.py) | Tests feed parsing and database operation behavior |
| [test_watch_source_files.py](./test_watch_source_files.py) | Tests watcher, staging, stability, and duplicate behavior |
| [PROJECT_LEARNING_GUIDE.txt](./PROJECT_LEARNING_GUIDE.txt) | Beginner-focused explanation and exercises |

## Folder layout

```text
<repository-root>/
|-- staged_files/                    # Default external drop folder
|   |-- hr_employee_changes.csv
|   `-- finance_salary_updates.jsonl
`-- Incremental_Data_usecase/
    `-- de_interview/
        |-- watch_source_files.py
        |-- ingest.py
        |-- db.py
        |-- source_files/            # Atomic staging destination
        |-- requirements.txt
        `-- README.md
```

The default input and staging paths are:

- **Drop folder:** `<repository-root>/staged_files`
- **Staging folder:** `<project>/source_files`

GitHub stores and displays the project. It does not run the watcher or receive files automatically.

## Prerequisites

- Windows PowerShell
- Python 3.10 or newer
- PostgreSQL 15 or newer
- Network access to the PostgreSQL server
- Permission to create a schema/table and add columns

Install the Python dependencies from this project directory:

```powershell
python -m pip install -r requirements.txt
```

## Configure PostgreSQL

Set connection variables in the same PowerShell process that starts the watcher.

```powershell
$env:PGHOST = "127.0.0.1"
$env:PGPORT = "5433"
$env:PGDATABASE = "meanlifestudies"
$env:PGUSER = "postgres"
$securePassword = Read-Host "PostgreSQL password" -AsSecureString
$env:PGPASSWORD = [System.Net.NetworkCredential]::new("", $securePassword).Password
```

`PGUSER` is required. `PGHOST`, `PGPORT`, and `PGDATABASE` use defaults in [db.py](./db.py), but must be set if the local PostgreSQL configuration differs.

Do not place the password in source code or feed files. Clear the process variables when finished:

```powershell
Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
$securePassword.Dispose()
```

## Run the pipeline

### 1. Start PostgreSQL

Start PostgreSQL and confirm that `postgres` can connect to the `meanlifestudies` database.

### 2. Start the watcher

Run from `Incremental_Data_usecase/de_interview`:

```powershell
python .\watch_source_files.py
```

The watcher creates the drop folder if needed, connects to PostgreSQL, initializes `de_interview.employees`, and continues running until `Ctrl+C`.

To use a different drop folder or staging directory:

```powershell
python .\watch_source_files.py `
  --input-directory "D:\source_drop" `
  --source-directory "D:\source_staging"
```

### 3. Deliver a file

Place a supported `.csv` or `.jsonl` file directly in the workspace-level `staged_files` folder.

The watcher:

1. Detects the file
2. Waits until its size and modification timestamp stop changing
3. Copies it atomically into `source_files`
4. Parses and validates the records
5. Applies the file in one PostgreSQL transaction
6. Logs a summary or error

Subfolders and unsupported file types are ignored.

### 4. Load one file directly

This is useful for troubleshooting or replaying a known feed:

```powershell
python .\ingest.py ..\..\staged_files\hr_employee_changes.csv
```

## Feed formats

Every record requires:

| Field | Rule |
| --- | --- |
| `EmployeeId` | Positive integer |
| `IsActive` | `A` for active or `D` for delete |

Header names are case-insensitive and accept camel-case or snake-case forms. `UpdatedAt` is accepted as a legacy alias for `UpdatedDate`; new feeds should use `UpdatedDate`.

### HR CSV

A complete active record includes all core employee fields:

```csv
EmployeeId,FirstName,LastName,Department,Salary,UpdatedDate,IsActive
9901,Ada,Patel,Engineering,88000.00,2026-12-27T09:00:00+00:00,A
```

### Finance JSONL

Each non-empty line is one JSON object:

```jsonl
{"EmployeeId":9901,"Salary":93000.00,"UpdatedDate":"2026-12-27T10:00:00+00:00","IsActive":"A"}
```

### Delete record

```jsonl
{"EmployeeId":9901,"IsActive":"D"}
```

## Update behavior

| Incoming record | Existing employee? | Result |
| --- | --- | --- |
| Complete `A` record | No | Insert new employee |
| Complete `A` record | Yes | Update changed core values |
| Partial `A` record | Yes | Update only supplied fields |
| Partial `A` record | No | Skip and count as unknown |
| `D` record | Yes | Hard delete the row |
| `D` record | No | Delete count remains zero |
| Unchanged record | Yes | Do not rewrite the row |
| Omitted employee | N/A | Leave the existing row unchanged |

Rules:

- `UpdatedDate` must include a timezone offset when supplied.
- `UpdatedDate` is required when inserting a complete employee.
- Salaries must be finite and non-negative.
- Blank or `null` optional values are treated as “not supplied.”
- Employees omitted from a feed are never deleted.
- The whole file succeeds or rolls back as one transaction.
- HR complete records should arrive before matching Finance salary updates.

PostgreSQL updates `updated_at` whenever a row is changed or inserted. Unchanged rows keep their previous `updated_at`.

## Dynamic columns

Additional source fields can create new nullable columns automatically.

Example:

```csv
EmployeeId,Salary,IsActive,Location Name
42,96000.00,A,Bangalore
```

The `Location Name` header becomes `location_name`.

Type inference follows the first nonblank values in the file:

| Values | PostgreSQL type |
| --- | --- |
| Integer-like values in 64-bit range | `BIGINT` |
| Very large integer or decimal values | `NUMERIC` |
| `true` / `false` | `BOOLEAN` |
| ISO date | `DATE` |
| ISO timestamp with timezone | `TIMESTAMPTZ` |
| ISO timestamp without timezone | `TIMESTAMP` |
| JSON object or array | `JSONB` |
| Leading-zero digits | `TEXT` |
| Other or mixed values | `TEXT` |

Once inferred, an existing column type is not changed automatically. Values incompatible with that type fail the file transaction. Normalize names to lowercase snake_case; duplicate normalized names or conflicts with core employee columns are rejected.

## Database target

Default database and table:

```text
Database: meanlifestudies
Schema:   de_interview
Table:    employees
```

Verify current employee data:

```sql
SELECT employee_id, first_name, last_name, department, salary,
       updated_date, updated_at
FROM de_interview.employees
ORDER BY employee_id;
```

List core and dynamically added columns:

```sql
SELECT column_name, data_type
FROM information_schema.columns
WHERE table_schema = 'de_interview'
  AND table_name = 'employees'
ORDER BY ordinal_position;
```

## Replay and delivery notes

- The watcher processes supported files already present when it starts.
- It handles created, modified, moved, and overwritten top-level files.
- Duplicate notifications are ignored by content hash while the process is running.
- Hashes are stored in memory only and are not durable replay tracking.
- Restarting the watcher can ingest supported files again.
- The source team drop folder is not automatically archived or cleared.
- A staged file becomes visible under `source_files` only after an atomic replace.
- Production use should add durable run/file tracking, archival, retries, and quarantine storage.
- If validation or database ingestion fails, correct the file and save it again to trigger another attempt.

For a clean local demonstration only, reset the table before replaying feeds:

```sql
TRUNCATE TABLE de_interview.employees;
```

**Warning:** `TRUNCATE` permanently removes every row from the table. It does not start, stop, or reset the watcher.

## Tests

Run the focused tests from this project directory:

```powershell
python -m unittest test_ingest_formats.py test_watch_source_files.py
```

## Troubleshooting

| Symptom or message | Check |
| --- | --- |
| `Set PGUSER before connecting to PostgreSQL` | Set `$env:PGUSER` in the same PowerShell process |
| Cannot connect | Verify PostgreSQL is running and host, port, database, user, and password |
| No file is processed | Confirm the watcher is running and the file is directly in `staged_files` |
| Unsupported file ignored | Use `.csv` or `.jsonl` |
| File did not become stable | Wait for the source copy to finish, then save or copy it again |
| Validation or transaction fails | Read the log, correct the feed, and save it again |
| Unknown partial update is skipped | Load a complete HR record for the employee before the Finance update |
| Database column already exists with a different type | Correct the data or perform a deliberate PostgreSQL migration |
