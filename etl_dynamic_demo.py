from datetime import datetime, timedelta
from airflow.decorators import dag, task # type: ignore[import-untyped]


@dag(
    dag_id="etl_dynamic_demo",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["learning"],
)
def etl_pipeline():

    @task
    def list_files() -> list[str]:
        return ["a.csv", "b.csv", "c.csv", "d.csv"]
    
    @task
    def process_file(filename: str) -> str:
        print(f"processing {filename}")
        return f"{filename} done"

    @task 
    def summarize(results: list[str]) -> int:
        print(f"total: {len(results)} files")
        return len(results)

    files = list_files()
    processed = process_file.expand(filename=files)
    summarize(processed)

etl_pipeline()
