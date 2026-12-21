# GCP Storage and BigQuery Examples

This folder contains two small Python examples, both configured with fixed GCP project and bucket identifiers in their source:

- `pipe1.py` creates a synthetic employee CSV locally and uploads it to `gs://mybucka/output/employees.csv`.
- `gcsto_bq.py` loads that GCS object into the BigQuery table `meanlifestudies.employees`, using schema autodetection and `WRITE_TRUNCATE` (each load replaces the table contents).
- `employees_info.csv` is a checked-in CSV; `pipe1.py` generates its own local CSV when run.

## Prerequisites and use

Use Python with `pandas`, `google-cloud-storage`, and `google-cloud-bigquery`, plus Google Cloud credentials configured through Application Default Credentials. Update the project, bucket, dataset, table, and object values in the scripts and grant the identity the required Storage and BigQuery permissions before use. Run `pipe1.py` before `gcsto_bq.py` if using the configured upload-to-load flow.

These scripts contact external Google Cloud services. Their cloud execution and the project/bucket identifiers have not been verified; running them can upload data and replace a BigQuery table. Confirm the target and permissions before executing.
