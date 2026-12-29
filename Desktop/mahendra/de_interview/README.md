# Incremental employee ingestion

A small local PostgreSQL pipeline that watches an external folder for HR and Finance CSV/JSONL feeds, stages stable files in this project, and applies each file as a transaction. It demonstrates incremental employee inserts, field-level updates, and explicit deletes.

> This is a fictional employee-data example for the assignment's incremental-ingestion exercise. It does not replace the original vote-data model.

For a beginner-focused walkthrough and hands-on exercises, see [PROJECT_LEARNING_GUIDE.txt](./PROJECT_LEARNING_GUIDE.txt).

![External-file ingestion workflow](./ingestion_workflow.png)

## How the workflow works

1. Start PostgreSQL and the watcher.
2. The source team drops or updates a `.csv` or `.jsonl` file in the workspace-level `staged_files` folder.
3. The watcher waits for the file to stop changing, copies it atomically into this project's `source_files` folder, and validates its records.
4. If valid, the watcher applies the file in one PostgreSQL transaction. Validation errors prevent the file from being applied; database errors roll back its changes and are logged.
5. PostgreSQL contains the latest employee state. The watcher remains active for the next delivery.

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

## Troubleshooting

| Message or symptom | What to check |
| --- | --- |
| `Set PGUSER before connecting to PostgreSQL` | Set `$env:PGUSER` in the same PowerShell window before starting the watcher. |
| Cannot connect to PostgreSQL | Confirm PostgreSQL is running and `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, and password are correct. |
| No file is processed | Confirm the watcher is still running, the file is directly in `staged_files`, and its extension is `.csv` or `.jsonl`. |
| File did not become stable | Ensure the source team has finished writing the file, then save or copy it again. |
| Invalid record / transaction fails | Read the logged validation or database error, correct the feed, and save it again. |
