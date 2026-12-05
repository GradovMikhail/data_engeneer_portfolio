from __future__ import annotations
import textwrap
from datetime import datetime
from airflow.models.dag import DAG # type: ignore
from airflow.operators.bash import BashOperator # type: ignore
from airflow.operators.python import PythonOperator # type: ignore
from airflow.operators.empty import EmptyOperator # type: ignore


def extract():
    print("extract: reading data")

def transform():
    print("transform: cleaning data")

def load():
    print("load: writing data")


with DAG(
    dag_id = "etl_demo",
    start_date = datetime(2026, 1, 1),
    schedule="0 12 * * *",
    catchup=False,
    tags=["learning"],
) as dag:

    extract = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )

    transform = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )

    load = PythonOperator(
        task_id="load",
        python_callable=load,
    )

    extract>>transform>>load
    

