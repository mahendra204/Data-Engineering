# PostgreSQL employee ingestion (Part 1 example)

The supplied assignment's Part 1 is incremental ingestion: insert new records and update existing records when the same ID arrives with changed values. This example uses fictional employees to demonstrate that pattern in PostgreSQL. It does not replace the assignment's vote data model.

## Files and flow

- `..\..\de_interview_sample_inputs\` — sample JSONL and CSV files stored in the workspace root, outside the `mahendra` project, so they can be moved into the watcher folder one at a time.
- `db.py` — reusable PostgreSQL connection and schema/table setup helpers. Connection settings come from environment variables.
- `ingest.py` — validates/parses JSONL or CSV, creates the schema/table if needed, and uses PostgreSQL `MERGE` to load `de_interview.employees`.
- `watch_source_files.py` — watches `source_files` and runs the same `MERGE` when a JSONL or CSV file is added or changed.
- `source_files\` — incoming folder for JSONL and CSV files.
- `requirements.txt` — PostgreSQL driver and file-watcher dependency.

The primary key on `employee_id` prevents duplicate target records. `MERGE` inserts new employees and updates existing rows only if a field changed. Each input file runs in one transaction, so invalid data or a database error rolls back that file's load. The script prints input/changed/unchanged counts and the resulting table.

## Run on Windows PowerShell

From this folder:

```powershell
python -m pip install -r requirements.txt
$env:PGHOST = "127.0.0.1"
$env:PGPORT = "5433"
$env:PGDATABASE = "meanlifestudies"
$env:PGUSER = "postgres"
$securePassword = Read-Host "PostgreSQL password" -AsSecureString
$env:PGPASSWORD = [System.Net.NetworkCredential]::new("", $securePassword).Password
try { python .\ingest.py } finally {
    Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
    $securePassword.Dispose()
}
```

Run a sample file from the sibling sample folder:

```powershell
python .\ingest.py ..\..\de_interview_sample_inputs\employees.jsonl
python .\ingest.py ..\..\de_interview_sample_inputs\employees.csv
```

Supported settings are `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, and `PGPASSWORD`. The database/table is `meanlifestudies.de_interview.employees`. Passwords belong in environment variables, not source files.

## Input and expected output

Each non-empty JSONL line must be an object with `EmployeeId`, `FirstName`, `LastName`, `Department`, `Salary`, and `UpdatedAt`. CSV files must have a header row with those fields; case-insensitive camel-case or snake-case headers are accepted (for example, `EmployeeId` or `employee_id`). Both formats require a positive employee ID, non-negative salary, and a timezone offset in `UpdatedAt`. Extra columns are ignored. These formats must represent the same employee table; arbitrary CSV schemas are not inferred.

For `employees.jsonl` on an empty table:

```text
Input rows: 5
Inserted or updated: 5
Unchanged: 0

employee_id | first_name | last_name | department | salary | updated_at
1001 | Aarav | Sharma | Engineering | 85000.00 | 2026-12-21T09:00:00+00:00
1002 | Meera | Rao | Finance | 72000.00 | 2026-12-21T09:00:00+00:00
1003 | Arjun | Patel | Engineering | 91000.00 | 2026-12-21T09:00:00+00:00
1004 | Diya | Kapoor | People | 68000.00 | 2026-12-21T09:00:00+00:00
1005 | Kabir | Das | Marketing | 75500.00 | 2026-12-21T09:00:00+00:00
```

An immediate rerun reports zero inserted/updated and five unchanged rows. If a later daily file has a changed salary or department for an existing ID, that target row is updated. Employees absent from a later file are not deleted.

## Automatic folder ingestion

1. Install the dependencies with `python -m pip install -r requirements.txt`.
2. Set `PGHOST` to `127.0.0.1`, `PGPORT` to `5433`, `PGDATABASE` to `meanlifestudies`, and `PGUSER` to `postgres` in PowerShell. Enter the password securely into the process environment; do not put it in a JSON file or source code.
3. Start the watcher from this folder:

   ```powershell
   $securePassword = Read-Host "PostgreSQL password" -AsSecureString
   $env:PGPASSWORD = [System.Net.NetworkCredential]::new("", $securePassword).Password
   try { python .\watch_source_files.py } finally {
       Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
       $securePassword.Dispose()
   }
   ```

4. Copy or save `.jsonl` or `.csv` files directly into `source_files`. The watcher handles new files, files moved into the folder, and changed/overwritten files with the same name. It waits until a file stops changing before ingestion. Other file extensions and subfolders are ignored.

   For example, copy one file, wait for its ingestion output, then copy the next:

   ```powershell
   Move-Item ..\..\de_interview_sample_inputs\employees_day1.jsonl .\source_files\
   ```

   After Day 1 finishes:

   ```powershell
   Move-Item ..\..\de_interview_sample_inputs\employees_day2.jsonl .\source_files\
   ```

   After Day 2 finishes:

   ```powershell
   Move-Item ..\..\de_interview_sample_inputs\employees_day3.jsonl .\source_files\
   ```
5. Keep the watcher running while uploading. Stop it with `Ctrl+C`.

The watcher processes supported files already in `source_files` when it starts. It keeps file hashes in memory to ignore duplicate filesystem events; after a restart, existing files are scanned again, and `MERGE` makes that safe. If a load fails, the error is logged and the file is retried when it is saved again. Updating the same employee ID changes that row; new IDs are inserted, unchanged records are skipped, and employees omitted from a file are not deleted.

Run the input-format and watcher tests with `python -m unittest test_ingest_formats.py test_watch_source_files.py`.

## Daily demonstration

These files use IDs `2001`–`2010` so they do not overwrite the original sample:

The base `employees.jsonl` uses today's date, 2026-12-21. Day 1, Day 2, and Day 3 represent 2026-12-22, 2026-12-23, and 2026-12-24 respectively. `UpdatedAt` records when that employee's data last changed, so unchanged rows keep their earlier timestamp in later files; this also keeps them unchanged during `MERGE`.

1. Run Day 1: `python .\ingest.py ..\..\de_interview_sample_inputs\employees_day1.jsonl`. It inserts employees 2001, 2002, and 2003.
2. Run Day 2: `python .\ingest.py ..\..\de_interview_sample_inputs\employees_day2.jsonl`. It updates employee 2001's salary, leaves employee 2002 unchanged, and inserts employee 2004. Employee 2003 is not in Day 2, so it remains in the table.
3. Run Day 3: `python .\ingest.py ..\..\de_interview_sample_inputs\employees_day3.jsonl`. It changes employees 2001 and 2003, leaves 2002 and 2004 unchanged, and inserts employees 2005–2010.

Expected counts:

```text
Day 1: Input rows: 3; Inserted or updated: 3; Unchanged: 0
Day 2: Input rows: 3; Inserted or updated: 2; Unchanged: 1
Day 3: Input rows: 10; Inserted or updated: 8; Unchanged: 2
```

After any run, inspect only the demonstration rows in PostgreSQL:

```sql
SELECT employee_id, first_name, department, salary, updated_at
FROM de_interview.employees
WHERE employee_id BETWEEN 2001 AND 2010
ORDER BY employee_id;
```

After Day 3 this returns IDs 2001–2010; employee 2001 has salary `90000.00`, employee 2003 has salary `82000.00`, and IDs 2005–2010 are new. Employees missing from a later file are not deleted. Run the files in order; re-running an older file afterward applies its older values again.

## Follow-up questions

1. **Production data quality:** Validate file shape and row types, enforce primary-key and domain constraints, quarantine invalid rows instead of losing an entire batch, record source/run metadata, and reconcile received, inserted, updated, unchanged, and rejected counts. Monitor volume and late-arriving files.
2. **Scaling to 10 TB plus 5 GB/day:** Use an analytical warehouse or lakehouse table format on object storage, partition by a useful low-cardinality date, track processed files, and maintain incremental aggregates. At that scale, account for changed partition keys and avoid scanning all historical data for every daily upsert.

## Assumptions

- `EmployeeId` is stable and uniquely identifies an employee.
- The latest daily record is authoritative; ingestion uses `MERGE` to insert or update but does not delete.
- `UpdatedAt` is supplied with a timezone. The sample values are UTC.
- The employee records are fictional and demonstrate ingestion behavior; the original assignment's source records are votes.
