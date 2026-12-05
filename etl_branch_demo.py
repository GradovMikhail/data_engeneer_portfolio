from datetime import datetime, timedelta
from airflow.decorators import dag, task # type: ignore[import-untyped]


@dag(
    dag_id="etl_demo_branch_demo",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["learning"],
)
def etl_branch():

    @task
    def extract() -> int:
        return 0

    @task.branch
    def choose_path(row_count: int) -> str:
        if row_count == 0:
            return "notify_empty"
        return "load"

    @task
    def load() -> None:
        print("load: writing data")

    @task
    def notify_empty() -> None:
        print("nothing to load - notifying")

    @task(trigger_rule="none_failed_min_one_success")
    def end() -> None:
        print("pipeline finished")

    row_count = extract()
    branch = choose_path(row_count)
    load_task = load()
    notify_task = notify_empty()

    branch >> [load_task, notify_task]
    [load_task, notify_task] >> end()

etl_branch()

