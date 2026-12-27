# PostgreSQL employee ingestion (Part 1 example)

The supplied assignment's Part 1 is incremental ingestion: insert new records and update existing records when the same ID arrives with changed values. This example uses fictional employees to demonstrate that pattern in PostgreSQL. It does not replace the assignment's vote data model.

## Files and flow

- `..\..\staged_files\` — external delivery/drop folder, outside the project. The source team saves or copies new and updated feeds here; the watcher stages stable files into `source_files\` before ingestion.
- `db.py` — reusable PostgreSQL connection and schema/table setup helpers. Connection settings come from environment variables.
- `ingest.py` — validates/parses JSONL or CSV, creates the schema/table if needed, upserts complete active employee records, applies field-level updates from department feeds, and physically deletes employees marked inactive.
- `watch_source_files.py` — watches the external `staged_files` folder, copies new or changed JSONL/CSV files into `source_files`, then ingests the staged copies.
- `source_files\` — project-side staging copy of the latest delivered file by name; do not use this as the source team's drop location.
- `requirements.txt` — PostgreSQL driver and file-watcher dependency.

The primary key on `employee_id` prevents duplicate target records. Each input file runs in one transaction, so invalid data or a database error rolls back that file's load. `A` records update only the fields supplied and `D` records delete the employee ID from PostgreSQL. Unknown IDs in partial updates are skipped and counted; the rest of the file continues. Only a complete employee record can insert a new row.

**Important:** copying a file does not start the framework. Start `watch_source_files.py` in a terminal and leave it running; it checks PostgreSQL once, keeps that connection open while watching, and closes it when stopped with `Ctrl+C`. Each file is still committed in its own transaction. The watcher scans supported files already in `staged_files` at startup and then listens for new, moved, or overwritten files. `source_files` is the project staging destination, not the watched folder.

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
try { python .\ingest.py .\source_files\hr_employee_changes.csv } finally {
    Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
    $securePassword.Dispose()
}
```

There are two department feed formats in `..\..\staged_files\`: HR sends CSV employee changes, while Finance sends JSONL salary updates.

```powershell
python .\ingest.py ..\..\staged_files\hr_employee_changes.csv
python .\ingest.py ..\..\staged_files\finance_salary_updates.jsonl
```

Supported settings are `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, and `PGPASSWORD`. The database/table is `meanlifestudies.de_interview.employees`. Passwords belong in environment variables, not source files.

## Input and expected output

Every record requires `EmployeeId` and `IsActive` (`A` or `D`). CSV headers accept case-insensitive camel-case or snake-case (for example, `EmployeeId`/`employee_id`, `IsActive`/`is_active`).

- **HR (`hr_employee_changes.csv`)**: new employees use `A` and must include all fields: `FirstName`, `LastName`, `Department`, `Salary`, and `UpdatedAt`. To remove an employee, send `EmployeeId` with `IsActive: "D"`; other fields are optional.
- **Finance (`finance_salary_updates.jsonl`)**: send `EmployeeId`, `Salary`, and `IsActive: "A"`. `UpdatedAt` may also be sent when the employee's last-change timestamp should advance.

Partial `A` rows update only the supplied fields, so one department does not overwrite another department's data. If a partial update refers to an unknown employee, that row is skipped, counted as `Skipped (unknown employee)`, and processing continues with the remaining rows. `D` deletes are idempotent. IDs must be positive, salaries non-negative, and any supplied `UpdatedAt` must include a timezone offset. Extra columns are ignored. The table stores the latest employee state; it does not store the inbound `IsActive` marker.

For `hr_employee_changes.csv` on an empty table:

```text
Input rows: 3
Inserted or updated: 2
Deleted: 0
Unchanged: 1

employee_id | first_name | last_name | department | salary | updated_at
2001 | Maya | Iyer | Engineering | 82000.00 | 2026-12-22T09:00:00+00:00
2002 | Rahul | Menon | Finance | 74000.00 | 2026-12-22T09:00:00+00:00
```

The `D` record for employee 2003 is harmless if that ID is not yet in the table. To see it delete a row, first ensure employee 2003 exists in PostgreSQL. An immediate rerun then reports no changes for existing active rows. Employees absent from a file are not deleted; deletion happens only for an explicit `D` record.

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

4. Have the source team save or copy `.jsonl` or `.csv` files directly into `..\..\staged_files\`. The watcher waits until a file stops changing, atomically stages it under the same name in `source_files`, and ingests that staged copy. New files, files moved into the folder, and changed/overwritten files are handled. Other file extensions and subfolders are ignored.

   To simulate a delivery with the sample feeds, copy them into the external drop folder:

   ```powershell
   Copy-Item .\source_files\hr_employee_changes_2.csv ..\..\staged_files\
   Copy-Item .\source_files\finance_salary_updates.jsonl ..\..\staged_files\
   ```
5. Keep the watcher running while uploading. Stop it with `Ctrl+C`.

The watcher processes supported files already in `staged_files` when it starts. It keeps hashes of external file contents in memory to ignore duplicate filesystem events; after a restart, external files are scanned and safely replayed through the idempotent upsert/delete logic. Each staged copy is written atomically so the loader never reads a partial copy. If a load fails, the error is logged and the file is retried when it is saved again. Updating the same active employee ID changes that row; new active IDs are inserted, unchanged records are skipped, and only explicit `D` records delete rows. Employees omitted from a file are not deleted.

By default, the watcher monitors the workspace-level `staged_files` folder and stages into this project's `source_files`. Override either path when starting it:

```powershell
python .\watch_source_files.py --input-directory "C:\path\to\external_drop" --source-directory .\source_files
```

Run the input-format and watcher tests with `python -m unittest test_ingest_formats.py test_watch_source_files.py`.

## Sample feed sequence

The HR CSV and Finance JSONL are the first set, using IDs 2001–2003. HR adds/updates employees 2001 and 2002 and sends a delete marker for 2003. Finance raises employee 2001's salary and sends an unchanged salary for employee 2002.

The second set has the `_2` suffix and uses different employees. After loading the first set, load `hr_employee_changes_2.csv`: it adds employees 3001 and 3002 and deletes employee 2001. Then load `finance_salary_updates_2.jsonl`: it updates the salaries of employees 3001 and 3002.

After any run, inspect only the demonstration rows in PostgreSQL:

```sql
SELECT employee_id, first_name, department, salary, updated_at
FROM de_interview.employees
WHERE employee_id BETWEEN 2001 AND 2003 OR employee_id BETWEEN 3001 AND 3002
ORDER BY employee_id;
```

After the first set, employee 2001 has salary `97000.00`; employee 2003 is deleted if it existed before the HR feed. After the `_2` set, employee 2001 is deleted, while employees 3001 and 3002 have salaries `110000.00` and `95000.00`.

## Follow-up questions

1. **Production data quality:** Validate file shape and row types, enforce primary-key and domain constraints, quarantine invalid rows instead of losing an entire batch, record source/run metadata, and reconcile received, inserted, updated, unchanged, and rejected counts. Monitor volume and late-arriving files.
2. **Scaling to 10 TB plus 5 GB/day:** Use an analytical warehouse or lakehouse table format on object storage, partition by a useful low-cardinality date, track processed files, and maintain incremental aggregates. At that scale, account for changed partition keys and avoid scanning all historical data for every daily upsert.

## Assumptions

- `EmployeeId` is stable and uniquely identifies an employee.
- HR provides complete rows for new employees and sends `D` markers for departures. Finance sends salary-only field-level updates; updates for unknown IDs are skipped rather than creating incomplete rows or blocking other records.
- When supplied, `UpdatedAt` must include a timezone. The sample values are UTC.
- The employee records are fictional and demonstrate ingestion behavior; the original assignment's source records are votes.
