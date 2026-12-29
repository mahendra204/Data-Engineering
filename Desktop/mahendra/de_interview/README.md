# Incremental employee ingestion

A small local PostgreSQL pipeline that watches an external folder for HR and Finance CSV/JSONL feeds, stages stable files in this project, and applies each file as a transaction. It demonstrates incremental employee inserts, field-level updates, and explicit deletes.

> This is a fictional employee-data example for the assignment's incremental-ingestion exercise. It does not replace the original vote-data model.

For a beginner-focused walkthrough and hands-on exercises, see [PROJECT_LEARNING_GUIDE.txt](./PROJECT_LEARNING_GUIDE.txt).

![External-file ingestion workflow](./ingestion_workflow.png)

## Architecture at a glance

The watcher runs locally on a machine that can read the delivery folder and connect to PostgreSQL. GitHub stores the project files; it is not part of the running ingestion path.

```mermaid
flowchart LR
    HR["HR feed<br/>CSV"] --> Drop["External drop folder<br/>staged_files"]
    Finance["Finance feed<br/>CSV or JSONL"] --> Drop

    subgraph Local["Local machine"]
        Drop --> Watcher["watch_source_files.py<br/>watch, stabilize, stage"]
        Watcher --> Stage["Project staging<br/>source_files/"]
        Stage --> Loader["ingest.py<br/>parse, validate, apply"]
        DBConfig["db.py<br/>connection and schema setup"] -.-> Loader
    end

    Loader -->|one transaction per file| Employees[("PostgreSQL<br/>de_interview.employees")]
    Loader -->|counts and rows| Console["Console output"]
    Watcher -->|errors and lifecycle| Log["Timestamped log messages"]
```

### Project map

| Component | Responsibility |
| --- | --- |
| `watch_source_files.py` | Watches the top level of the delivery folder, waits for files to stabilize, stages them, and avoids duplicate processing of unchanged content during the current run. |
| `ingest.py` | Reads CSV or JSONL, validates records, infers types for new optional columns, and applies one file in a database transaction. |
| `db.py` | Reads PostgreSQL environment settings and creates or upgrades the `de_interview.employees` schema. |
| `source_files/` | Holds the latest project-side staged copy for each incoming filename. |
| `test_ingest_formats.py` | Tests parsing, validation, schema evolution, and record update behavior using mocked database calls. |
| `test_watch_source_files.py` | Tests file ordering, staging, and watcher behavior without a live PostgreSQL server. |
| `ingestion_workflow.png` | Static overview image of the file-ingestion path. |

## How the workflow works

The watcher scans supported files already in the drop folder at startup, then reacts to new, moved, or modified files. It watches only the top level of the folder.

```mermaid
flowchart TD
    Start["Start watcher"] --> Connect["Connect to PostgreSQL"]
    Connect --> Scan["Scan existing files and watch for filesystem events"]
    Scan --> Supported{"CSV or JSONL?"}
    Supported -->|No| Ignore["Ignore file"]
    Supported -->|Yes| Quiet["Wait for quiet period and stable file size"]
    Quiet --> Stable{"Stable before timeout?"}
    Stable -->|No| LogTimeout["Log timeout; do not ingest"]
    Stable -->|Yes| Hash["Calculate file content hash"]
    Hash --> Duplicate{"Same content already processed<br/>at this path this run?"}
    Duplicate -->|Yes| Wait["Wait for next event"]
    Duplicate -->|No| External{"Already in project staging?"}
    External -->|No| AtomicCopy["Copy to source_files/ using a temporary file<br/>then atomic replace"]
    External -->|Yes| Read["Parse and validate the entire file"]
    AtomicCopy --> VerifyCopy{"Source and staged copy<br/>still match?"}
    VerifyCopy -->|No| Reschedule["Schedule latest file contents again"]
    VerifyCopy -->|Yes| Read
    Read --> Valid{"All records valid?"}
    Valid -->|No| LogError["Log error; make no database changes"]
    Valid -->|Yes| Transaction["Begin one database transaction"]
    Transaction --> Schema["Ensure table and add inferred<br/>optional columns if needed"]
    Schema --> Apply["Apply each record"]
    Apply --> DBOK{"Database operations succeed?"}
    DBOK -->|No| Rollback["Roll back this file and log error"]
    DBOK -->|Yes| Commit["Commit file transaction<br/>print summary and table rows"]
    Commit --> Changed{"Source changed during ingestion?"}
    Changed -->|Yes| Reschedule
    Changed -->|No| Wait
    Ignore --> Wait
    LogTimeout --> Wait
    LogError --> Wait
    Rollback --> Wait
    Reschedule --> Wait
    Wait --> Scan
```

Each file is independent: a parse/validation failure prevents that file from reaching the database transaction, and a database failure rolls back that file. Previously committed files are not rolled back.

GitHub hosts the code and documentation; it does not run the watcher. Run the watcher on a machine that can access both PostgreSQL and the source team's drop folder.

## Folders and files

| Path | Purpose |
| --- | --- |
| `..\..\staged_files\` | Workspace-level local drop folder watched by default. Put incoming feeds here. |
| `source_files\` | Project-side staging copy of the latest file with each name. The watcher writes here; it is not the source team's drop folder. |
| `watch_source_files.py` | Watches the drop folder, stages stable files, and calls the loader. |
| `ingest.py` | Parses and validates CSV/JSONL records and applies incremental changes. |
| `db.py` | Reads PostgreSQL connection settings and creates the schema/table when needed. |
| `requirements.txt` | Python dependencies for PostgreSQL and filesystem watching. |
| `test_ingest_formats.py`, `test_watch_source_files.py` | Focused automated tests for the loader and watcher. |
| `PROJECT_LEARNING_GUIDE.txt` | Longer beginner-oriented explanation and exercises. |
| `ingestion_workflow.png` | Static overview image of the workflow. |

The default drop-folder path is calculated from the project location. To watch a different folder, pass `--input-directory`; `--source-directory` can also override the staging destination.

## Run locally (Windows PowerShell)

Use PostgreSQL 15 or newer. From this project's directory:

```powershell
python -m pip install -r requirements.txt

$env:PGHOST = "127.0.0.1"
$env:PGPORT = "5433"
$env:PGDATABASE = "meanlifestudies"
$env:PGUSER = "postgres"  # Replace with your PostgreSQL user if different
$securePassword = Read-Host "PostgreSQL password" -AsSecureString
$env:PGPASSWORD = [System.Net.NetworkCredential]::new("", $securePassword).Password

try {
    python .\watch_source_files.py
} finally {
    Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
    $securePassword.Dispose()
}
```

`PGUSER` is required. The other connection variables have defaults in `db.py`, but set them if your PostgreSQL configuration differs. The database user must be allowed to create the schema/table and add columns. The password stays in the current PowerShell process environment; do not put it in source code or feed files.

| Variable | Required? | Default | Purpose |
| --- | --- | --- | --- |
| `PGHOST` | No | `127.0.0.1` | PostgreSQL server host. |
| `PGPORT` | No | `5433` | PostgreSQL server port. |
| `PGDATABASE` | No | `meanlifestudies` | Database containing the target schema. |
| `PGUSER` | Yes | None | PostgreSQL login role. |
| `PGPASSWORD` | No | None | Password for the login role; set it in the current process environment. |

The watcher connects to PostgreSQL when it starts and stays running until you press `Ctrl+C`. To use another drop folder:

```powershell
python .\watch_source_files.py --input-directory "D:\source_drop"
```

To load one file without starting the watcher:

```powershell
python .\ingest.py ..\..\staged_files\hr_employee_changes.csv
```

## Feed format and update behavior

Every record requires `EmployeeId` and `IsActive` (`A` for active, `D` for delete). IDs must be positive. CSV headers accept case-insensitive camel-case or snake-case forms, such as `EmployeeId`/`employee_id`.

**HR CSV:** a new employee needs a complete active record:

```csv
EmployeeId,FirstName,LastName,Department,Salary,UpdatedDate,IsActive
9901,Ada,Patel,Engineering,88000.00,2026-12-27T09:00:00+00:00,A
```

**Finance JSONL:** each line is a separate JSON object. A salary-only update changes only the supplied field:

```jsonl
{"EmployeeId":9901,"Salary":93000.00,"UpdatedDate":"2026-12-27T10:00:00+00:00","IsActive":"A"}
```

Behavior to expect:

- A complete active record inserts a new employee or updates changed values for an existing ID.
- A partial active record updates only the fields it supplies. A partial update for an unknown ID is skipped and counted; it does not create an incomplete employee.
- A `D` record deletes that ID. Employees omitted from a feed are not deleted.
- Unchanged values are not rewritten. Each file succeeds or rolls back as a whole transaction.
- Deliver an HR feed before its matching Finance feed, and wait for HR ingestion to finish. Finance updates need the employee row to exist first.

The record-level decision path is:

```mermaid
flowchart TD
    Record["Read one record"] --> Status{"IsActive"}
    Status -->|D| Delete["Delete matching employee_id<br/>No match means zero rows deleted"]
    Status -->|A| Complete{"All core fields supplied?"}
    Complete -->|Yes| Upsert["Insert new employee or update<br/>changed core fields"]
    Complete -->|No| Existing{"Employee already exists?"}
    Existing -->|Yes| Partial["Update only supplied nonblank fields"]
    Existing -->|No| Skip["Skip and count as unknown employee"]
    Upsert --> Next["Continue to next record"]
    Partial --> Next
    Delete --> Next
    Skip --> Next
```

The core fields required for a new active employee are `FirstName`, `LastName`, `Department`, `Salary`, and `UpdatedDate`, in addition to the required `EmployeeId` and `IsActive`. For an existing employee, an active record can contain a subset of those fields. Blank or null optional fields are treated as “not supplied,” not as instructions to clear existing values.

`UpdatedDate` is the source record timestamp. It must include a timezone offset when supplied and is required when inserting a new employee. PostgreSQL sets `updated_at` to the current time whenever a row is inserted or its data changes; unchanged rows keep their prior `updated_at`. A hard delete removes the row, so no `updated_at` remains for it. Legacy `UpdatedAt` input headers are accepted as `UpdatedDate` for existing feeds; new feeds should use `UpdatedDate`. Salaries must be finite and non-negative.

### Automatic columns for new fields

The employee core fields remain fixed, but additional CSV headers and JSONL keys are schema-evolved automatically:

- A new field with a nonblank value creates a nullable PostgreSQL column the first time it is loaded. For example, `Location Name` becomes `location_name`.
- New column types are inferred from the file's values: integer-like values become `BIGINT` (`NUMERIC` if outside its range), decimals become `NUMERIC`, booleans become `BOOLEAN`, ISO dates/timestamps become date/time types, JSON objects or arrays become `JSONB`, and uncertain or mixed values become `TEXT`.
- Digit strings with leading zeroes stay `TEXT` to avoid losing those zeroes.
- Existing columns and values are preserved when a later file omits a field. Blank or null optional values also mean "not supplied"; they do not clear a stored value.
- A column's type is selected when it is first created. Later data does not silently change that type; incompatible values fail that file's transaction. Type changes require an explicit migration.
- New field names are normalized to lowercase snake_case. Duplicate names after normalization and collisions with core employee fields are rejected.

CSV uses double quotes for quoted values. Single quotes are literal characters; use `Bangalore`, not `'Bangalore'`, if the stored text should not include quote characters.

## Delivery and replay notes

- The watcher handles supported files already present at startup, as well as new, moved, or overwritten files. It watches only the top level of the drop folder; subfolders and other extensions are ignored.
- The source file remains in `staged_files`; its latest staged copy is written to `source_files` using an atomic replace, so the loader does not read a partial copy.
- Duplicate filesystem notifications are ignored by content hash while the watcher is running. Hashes are kept in memory, not in a durable ingestion ledger. On restart, supported files in `staged_files` are scanned and may be ingested again.
- Keep only feeds you intend to replay in the drop folder. The watcher does not automatically archive or remove delivered files. For long-term production use, add durable file/run tracking, archiving, and a quarantine process.
- If a file or database error is logged, correct the problem and save the file again to trigger another attempt.

## Verify the result

The target is database `meanlifestudies`, schema `de_interview`, table `employees`:

```sql
SELECT employee_id, first_name, last_name, department, salary, updated_date, updated_at
FROM de_interview.employees
ORDER BY employee_id;
```

The fixed columns are `employee_id` (primary key), `first_name`, `last_name`, `department`, `salary`, `updated_date`, and `updated_at`. Additional columns are created from supplied extra fields and are nullable. `updated_date` records the source's timestamp; `updated_at` records when PostgreSQL last inserted or changed the row.

List the core and automatically added columns:

```sql
SELECT column_name, data_type
FROM information_schema.columns
WHERE table_schema = 'de_interview' AND table_name = 'employees'
ORDER BY ordinal_position;
```

For a clean local demonstration only, you can empty the table before replaying feeds:

```sql
TRUNCATE TABLE de_interview.employees;
```

**Warning:** `TRUNCATE` permanently removes every row in this table. Run it only when you intend to reset the demonstration data, and do so before starting or restarting the watcher.

Run the focused tests from this directory:

```powershell
python -m unittest test_ingest_formats.py test_watch_source_files.py
```

These tests do not require a live PostgreSQL server; database operations in the unit tests are mocked.

## Troubleshooting

| Message or symptom | What to check |
| --- | --- |
| `Set PGUSER before connecting to PostgreSQL` | Set `$env:PGUSER` in the same PowerShell window before starting the watcher. |
| Cannot connect to PostgreSQL | Confirm PostgreSQL is running and `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, and password are correct. |
| No file is processed | Confirm the watcher is still running, the file is directly in `staged_files`, and its extension is `.csv` or `.jsonl`. |
| File did not become stable | Ensure the source team has finished writing the file, then save or copy it again. |
| Invalid record / transaction fails | Read the logged validation or database error, correct the feed, and save it again. |
| Partial update is skipped | Confirm that an HR or other complete active record for the employee was ingested first. A partial update does not create an employee. |
| New optional field fails to load | Check the inferred column type and make sure later values are compatible. Existing column types are not changed automatically. |
| Files are processed again after restart | This is expected: processed hashes are in memory only, and files still in the drop folder are scanned at startup. |
