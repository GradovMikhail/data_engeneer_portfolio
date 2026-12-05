from datetime import datetime
from airflow import DAG # type: ignore
from airflow.operators.bash import BashOperator # type: ignore
from airflow.operators.python import PythonOperator # type: ignore
from airflow.operators.empty import EmptyOperator # type: ignore


def extract() -> str:
    print("extract: reading data")
    return "rows=1000"

def transform(**context) -> str:
    ti=context["ti"]
    rows=ti.xcom_pull(task_ids="extract")
    print(f"transform: got {rows}")
    return "cleaned"

def load(**context) -> None:
    ti=context["ti"]
    cleaned=ti.xcom_pull(task_ids="transform")
    print(f"load: writing {cleaned}")


with DAG(
    dag_id="etl_demo",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["learning"],
) as dag:


    task_extract=PythonOperator(
        task_id="extract",
        python_callable=extract,
    )

    task_transform=PythonOperator(
        task_id="transform",
        python_callable=transform,
    )

    task_load=PythonOperator(
        task_id="load",
        python_callable=load,
    )


    task_extract >> task_transform >> task_load
    

