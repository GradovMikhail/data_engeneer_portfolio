from datetime import datetime, timedelta
from airflow.decorators import dag, task # type: ignore[import-untyped]


@dag(
    dag_id="etl_demo_tf",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["learning"],
)
def etl_pipeline():

    @task
    def extract() -> str:
        print("extract: reading data")
        return "rows=1000"
    
    @task
    def transform(rows: str) -> str:
        print(f"transform: got {rows}")
        return "cleaned"

    @task
    def load(cleaned: str) -> None:
        print(f"load: writing {cleaned}")

    load(transform(extract()))

etl_pipeline()
