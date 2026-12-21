# Single-File CSV Transformation

This small pandas example reads the steel-industry CSV, uppercases its column names, parses `DATE_TIME`, and filters for `Light_Load` records from June that fall on Saturday. It writes the filtered rows to a separate CSV file; it is a local batch script rather than a distributed Spark pipeline.

## Files

- `script.py` - transformation logic.
- `Steel_industryinput.csv` - input data, read from `data\\Steel_industryinput.csv` relative to the current working directory.

## Run

From this folder, install pandas and run `python script.py`. Before running, confirm that the input path resolves: the checked-in CSV is in this folder, while the script currently expects a `data` subfolder. The output path in the script is an absolute Windows path from the original author's machine (`C:\\Users\\mahen\\Desktop\\projml\\mlops\\files\\out.csv`); change it to a writable destination on your machine before running.
