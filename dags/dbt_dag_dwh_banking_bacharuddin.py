from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os
import duckdb
import pandas as pd

# Path to your dbt project inside the container
DBT_PROJECT_DIR = "/opt/airflow/dbt/banking_dwh_dbt_airflow_bacharuddin"

# dbt environment variables to ensure correct path resolution
dbt_env = {
    "DBT_PROFILES_DIR": DBT_PROJECT_DIR,
    "DBT_PROJECT_DIR": DBT_PROJECT_DIR,
    "PATH": "/home/airflow/.local/bin:/usr/local/bin:/usr/bin:/bin",
}


def export_raw_csv_to_data_folder():
    """
    Menyimpan data mentah ke folder data/raw dalam format CSV.
    Exports seed tables from DuckDB to CSV files.
    """
    import os

    # Create raw data directory
    raw_data_dir = "/opt/airflow/data/raw"
    os.makedirs(raw_data_dir, exist_ok=True)
    print(f"Created directory: {raw_data_dir}")

    # Connect to DuckDB
    db_path = f"{DBT_PROJECT_DIR}/banking_dwh_dbt_airflow_bacharuddin.duckdb"
    print(f"Connecting to DuckDB: {db_path}")
    conn = duckdb.connect(db_path, read_only=True)

    # Tables to export
    tables = ['main.customers', 'main.accounts', 'main.transactions']

    try:
        for table in tables:
            try:
                # Query table
                result = conn.execute(f"SELECT * FROM {table}")
                df = result.df()

                # Get table name
                table_name = table.split('.')[-1]
                csv_path = os.path.join(raw_data_dir, f"{table_name}.csv")

                # Save to CSV
                df.to_csv(csv_path, index=False)
                print(f"✓ Saved {table_name}.csv ({len(df)} rows)")

            except Exception as e:
                print(f"✗ Error exporting {table}: {str(e)}")

    finally:
        conn.close()
        print("Database connection closed")


with DAG(
    dag_id="dbt_dwh_banking_bacharuddin",
    start_date=datetime(2025, 12, 5),
    schedule="0 3,19 * * *",  # 3:00 AM and 7:00 PM daily
    catchup=False,
) as dag:

    # Step 1: extract_data using dbt seed
    step_1_extract_data = BashOperator(
        task_id="step_1_extract_data",
        bash_command=(
            f"pip install --user -q dbt-duckdb && "
            f"cd {DBT_PROJECT_DIR} && "
            f"export DBT_PROFILES_DIR={DBT_PROJECT_DIR} && "
            f"dbt seed --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"
        ),
        env=dbt_env
    )

    # Step 2: save_raw_csv
    step_2_save_raw_csv = PythonOperator(
        task_id="step_2_save_raw_csv",
        python_callable=export_raw_csv_to_data_folder,
    )

    # Step 2.1: dbt debug
    step_2_1_dbt_debug = BashOperator(
        task_id="step_2_1_dbt_debug",
        bash_command=(
            f"pip install --user -q dbt-duckdb && "
            f"cd {DBT_PROJECT_DIR} && "
            f"export DBT_PROFILES_DIR={DBT_PROJECT_DIR} && "
            f"dbt debug --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"
        ),
        env=dbt_env
    )

    # Step 2.2: dbt test
    step_2_2_dbt_test = BashOperator(
        task_id="step_2_2_dbt_test",
        bash_command=(
            f"pip install --user -q dbt-duckdb && "
            f"cd {DBT_PROJECT_DIR} && "
            f"export DBT_PROFILES_DIR={DBT_PROJECT_DIR} && "
            f"dbt test --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"
        ),
        env=dbt_env
    )

    # Step 3: run_dbt_transform using dbt run
    step_3_run_dbt_transform = BashOperator(
        task_id="step_3_run_dbt_transform",
        bash_command=(
            f"pip install --user -q dbt-duckdb && "
            f"cd {DBT_PROJECT_DIR} && "
            f"export DBT_PROFILES_DIR={DBT_PROJECT_DIR} && "
            f"dbt run --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"
        ),
        env=dbt_env
    )

    # Step 4: validate_output using dbt build
    step_4_validate_output = BashOperator(
        task_id="step_4_validate_output",
        bash_command=(
            f"pip install --user -q dbt-duckdb && "
            f"cd {DBT_PROJECT_DIR} && "
            f"export DBT_PROFILES_DIR={DBT_PROJECT_DIR} && "
            f"dbt build --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"
        ),
        env=dbt_env
    )

    # Define execution order
    step_1_extract_data >> step_2_save_raw_csv >> step_2_1_dbt_debug >> step_2_2_dbt_test >> step_3_run_dbt_transform >> step_4_validate_output
