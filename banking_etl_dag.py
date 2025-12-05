from __future__ import annotations

import logging
import shutil
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
import os
from typing import List

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator


DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


AIRFLOW_ROOT = Path(__file__).resolve().parents[1]
DB_FILE = AIRFLOW_ROOT / "banking_dwh_dbt_airflow_bacharuddin.duckdb"
TMP_EXTRACT_DIR = AIRFLOW_ROOT / "data" / "tmp" / "extracted"
RAW_DIR = AIRFLOW_ROOT / "data" / "raw"
PROJECT_ROOT = AIRFLOW_ROOT


def _ensure_dirs():
    TMP_EXTRACT_DIR.mkdir(parents=True, exist_ok=True)
    RAW_DIR.mkdir(parents=True, exist_ok=True)


def extract_data(**context) -> List[str]:
    """Connect to the DuckDB file and export a small set of known tables into a temporary folder.

    Returns a list of file paths (strings) placed in `tmp/extracted/` and pushes it to XCom.
    """
    try:
        import duckdb
        import pandas as pd
    except Exception as exc:
        raise AirflowException(
            "Missing dependency: ensure `duckdb` and `pandas` are installed") from exc

    _ensure_dirs()

    if not DB_FILE.exists():
        raise AirflowException(f"DuckDB file not found: {DB_FILE}")

    conn = duckdb.connect(database=str(DB_FILE))

    # prefer commonly expected table names; fall back to any available tables
    candidate_tables = ["accounts", "customers", "transactions",
                        "stg_account", "stg_customer", "stg_transaction"]

    try:
        existing = [r[0] for r in conn.execute("SHOW TABLES").fetchall()]
    except Exception:
        existing = []

    to_extract = [t for t in candidate_tables if t in existing]
    if not to_extract:
        # fallback: try to extract all tables found
        to_extract = existing

    if not to_extract:
        raise AirflowException("No tables found in DuckDB to extract")

    written_files: List[str] = []
    for table in to_extract:
        try:
            df = conn.execute(f"SELECT * FROM {table}").df()
        except Exception as exc:
            logging.warning(
                "Skipping table %s due to read error: %s", table, exc)
            continue

        out_path = TMP_EXTRACT_DIR / f"{table}.csv"
        df.to_csv(out_path, index=False)
        written_files.append(str(out_path))
        logging.info("Wrote extracted table %s -> %s (rows=%s)",
                     table, out_path, len(df))

    if not written_files:
        raise AirflowException("Extraction produced no output files")

    # push list of files to XCom
    return written_files


def save_raw_csv(**context):
    """Move files produced by `extract_data` into `data/raw`.

    Reads list of files from XCom (return value of `extract_data`).
    """
    ti = context["ti"]
    files = ti.xcom_pull(task_ids="extract_data")
    if not files:
        raise AirflowException("No extracted files found in XCom")

    _ensure_dirs()

    saved: List[str] = []
    for f in files:
        src = Path(f)
        if not src.exists():
            logging.warning("Extracted file missing: %s", src)
            continue
        dest = RAW_DIR / src.name
        shutil.copy(src, dest)
        saved.append(str(dest))
        logging.info("Saved raw CSV: %s", dest)

    if not saved:
        raise AirflowException("No files could be saved to raw data folder")

    return saved


def _find_dbt_project_dir(start: Path) -> Path | None:
    """Search upward from `start` for `dbt_project.yml` and return the folder path.

    Returns None if not found within a few parents.
    """
    p = start
    for _ in range(6):
        if (p / "dbt_project.yml").exists():
            return p
        if p.parent == p:
            break
        p = p.parent
    return None


def run_dbt_transform(**context):
    """Run `dbt run` in the detected dbt project directory.

    Detection order:
      1. `DBT_PROJECT_DIR` environment variable (if set)
      2. search upward from `AIRFLOW_ROOT` for `dbt_project.yml`
      3. fallback to `PROJECT_ROOT`
    """
    cmd = ["dbt", "run", "--profiles-dir", "."]

    env_dir = os.getenv("DBT_PROJECT_DIR")
    if env_dir:
        dbt_dir = Path(env_dir)
        logging.info("Using DBT_PROJECT_DIR from env: %s", dbt_dir)
    else:
        found = _find_dbt_project_dir(AIRFLOW_ROOT)
        if found:
            dbt_dir = found
            logging.info("Found dbt_project.yml at: %s", dbt_dir)
        else:
            dbt_dir = PROJECT_ROOT
            logging.info(
                "No dbt_project.yml found; falling back to PROJECT_ROOT: %s", dbt_dir)

    logging.info("Running dbt: %s (cwd=%s)", " ".join(cmd), dbt_dir)
    proc = subprocess.run(cmd, cwd=str(dbt_dir),
                          capture_output=True, text=True)
    logging.info("dbt stdout:\n%s", proc.stdout)
    logging.info("dbt stderr:\n%s", proc.stderr)

    if proc.returncode != 0:
        raise AirflowException(
            f"dbt run failed (rc={proc.returncode}). See logs for details")

    return proc.stdout


def validate_output(**context):
    """Basic validation of transformation output in DuckDB after dbt run.

    Checks that `fact_transaction` and `dim_customer` exist and have >0 rows,
    and that key columns are not null.
    """
    try:
        import duckdb
    except Exception as exc:
        raise AirflowException(
            "Missing dependency: ensure `duckdb` is installed") from exc

    if not DB_FILE.exists():
        raise AirflowException(f"DuckDB file not found: {DB_FILE}")

    conn = duckdb.connect(database=str(DB_FILE))

    checks = [
        {
            "table": "fact_transaction",
            "min_rows": 1,
            "not_null": ["transaction_id", "account_id", "customer_id"],
        },
        {
            "table": "dim_customer",
            "min_rows": 1,
            "not_null": ["customer_id", "email"],
        },
    ]

    existing = {r[0] for r in conn.execute("SHOW TABLES").fetchall()}

    errors: List[str] = []
    for check in checks:
        t = check["table"]
        if t not in existing:
            errors.append(f"Missing expected table: {t}")
            continue

        row_count = conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        if row_count < check["min_rows"]:
            errors.append(f"Table {t} has too few rows: {row_count}")

        for col in check["not_null"]:
            try:
                nulls = conn.execute(
                    f"SELECT COUNT(*) FROM {t} WHERE {col} IS NULL").fetchone()[0]
            except Exception:
                errors.append(f"Column {col} missing in table {t}")
                continue
            if nulls > 0:
                errors.append(f"Table {t} has {nulls} NULL values in {col}")

    if errors:
        msg = "Validation failed:\n" + "\n".join(errors)
        logging.error(msg)
        raise AirflowException(msg)

    logging.info("Validation passed: all checks OK")
    return True


with DAG(
    dag_id="banking_etl",
    default_args=DEFAULT_ARGS,
    description="ETL DAG: extract from DuckDB -> save raw CSV -> dbt run -> validate",
    schedule=None,
    start_date=datetime(2025, 12, 1),
    catchup=False,
) as dag:

    t1 = PythonOperator(
        task_id="extract_data",
        python_callable=extract_data,
    )

    t2 = PythonOperator(
        task_id="save_raw_csv",
        python_callable=save_raw_csv,
    )

    t3 = PythonOperator(
        task_id="run_dbt_transform",
        python_callable=run_dbt_transform,
    )

    t4 = PythonOperator(
        task_id="validate_output",
        python_callable=validate_output,
    )

    t1 >> t2 >> t3 >> t4
