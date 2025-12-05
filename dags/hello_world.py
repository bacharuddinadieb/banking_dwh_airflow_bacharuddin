from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta


def print_hello():
    print("Hello, World!")
    return "success"


with DAG(
    dag_id='hello_world_dag',
    start_date=datetime(2024, 1, 1),
    schedule=timedelta(minutes=1),
    catchup=False
) as dag:
    hello_task = PythonOperator(
        task_id='print_hello_task',
        python_callable=print_hello
    )
