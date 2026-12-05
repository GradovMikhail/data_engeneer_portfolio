from datetime import datetime
from airflow import DAG # type: ignore
from airflow.operators.bash import BashOperator # type: ignore
from airflow.operators.python import PythonOperator # type: ignore
from airflow.operators.empty import EmptyOperator # type: ignore


def extract() -> None:
    print("extract: reading data")

def transform() -> None:
    print("transform: cleaning data")

def load() -> None:
    print("load: writing data")


with DAG(
    dag_id = "etl_demo",
    start_date = datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["learning"],
) as dag:

    start = EmptyOperator(task_id="start")

    task_extract = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )

    task_transform = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )

    task_load = PythonOperator(
        task_id="load",
        python_callable=load,
    )

    end = EmptyOperator(task_id="end")

    start >> task_extract >> task_transform >> task_load >> end
