# Fintech Payments Pipeline

[![Tests](https://github.com/Reuben-jeffery/fintech-payments-pipeline/actions/workflows/tests.yml/badge.svg)](https://github.com/Reuben-jeffery/fintech-payments-pipeline/actions/workflows/tests.yml)

A daily data pipeline that cleans payment data, flags suspicious transfers and loads the results into Snowflake for reporting. Airflow runs it every day at 6am.

**On a typical day:** 1,030 raw payments go in, 50 bad rows are removed, 980 clean payments come out, and 3 customers are flagged.

All data is made up. The AWS parts run locally on [Floci](https://github.com/floci-io/floci), an open-source AWS emulator. Snowflake is a real cloud account.

## How it works

```mermaid
flowchart LR
    A[Generate<br/>Python] --> B[(S3 raw)]
    B --> C[Clean and flag<br/>Spark]
    C --> D[(S3 clean)]
    D --> E{Quality<br/>checks}
    E -- pass --> F[(Iceberg tables<br/>Glue catalog)]
    F --> G[(Snowflake)]
    G --> H[Daily report<br/>SQL view]
    E -- fail --> X[Pipeline stops]
```

| Step | File | What it does |
|---|---|---|
| 1 | `generate_payments.py` | Creates a day of payments, with duplicates and missing customer IDs added on purpose |
| 2 | `clean_payments.py` | Removes bad rows and flags suspicious customers with Spark |
| 3 | `check_quality.py` | Runs 7 checks and stops the pipeline if any fail |
| 4 | `load_iceberg.py` | Loads the clean data into Iceberg tables |
| 5 | `load_snowflake.py` | Loads the clean data into Snowflake |

`dags/payments_pipeline.py` runs these steps in order. `reports.sql` builds the daily report.

**A customer is flagged** after 5 or more successful transfers of ₦500,000 or more within 10 minutes.

## Design choices

- **Safe to run twice.** Each run replaces only its own day, so a re-run never creates duplicates.
- **Bad data stops early.** The checks run before anything reaches the final tables.
- **No passwords in the code.** The pipeline signs in to Snowflake as a service user with a key kept outside the repo.
- **Tested on every push.** GitHub Actions tests the cleaning, flagging and quality rules.

## Problems I hit and fixed

- **The data vanished after a restart.** Floci keeps everything in memory by default. I moved it to Docker Compose with a volume and disk storage.
- **The quality check ran at the wrong time.** It started alongside the first step, so it could not block bad data. The start times in Airflow gave it away, and I corrected the task order.
- **Snowflake rejected the pipeline's login.** The error blamed the key, but the service user had never been created because only part of the setup script had run.

## Run it yourself

You need Docker, Python 3.10, Java 17, Terraform and a Snowflake account.

```bash
git clone https://github.com/Reuben-jeffery/fintech-payments-pipeline.git
cd fintech-payments-pipeline
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt pytest

docker compose up -d
terraform -chdir=terraform init
terraform -chdir=terraform apply

python generate_payments.py 2026-12-28
python clean_payments.py 2026-12-28
python check_quality.py 2026-12-28
python load_iceberg.py 2026-12-28
```

For Snowflake, add a connection called `payments` to `~/.snowflake/connections.toml`, then run `python load_snowflake.py 2026-12-28`.

For the daily schedule, install Airflow 3.1.5 in `~/airflow-venv` and run `bash start_airflow.sh`. Airflow opens at http://localhost:8081.

Run the tests with `pytest`.

## Next steps

- Run Spark on EMR Serverless
- Deploy to a real AWS account
- Send an alert when a run fails

## Built with

Python, SQL, Apache Spark, Apache Iceberg, Apache Airflow, Snowflake, Terraform, Docker and GitHub Actions