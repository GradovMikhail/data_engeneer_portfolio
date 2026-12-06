from datetime import datetime
from io import BytesIO

import pandas as pd
import requests
from airflow.decorators import dag, task  # type: ignore[import-untyped]
from airflow.providers.postgres.hooks.postgres import PostgresHook  # type: ignore[import-untyped]

CONN_ID = "Postgres_dwh"

FILES = {
    "dim_channel": "https://github.com/GradovMikhail/dwh-analytics-portfolio/blob/main/06-source/DimChannel.xlsx",
    #"dim_date": "https://github.com/GradovMikhail/dwh-analytics-portfolio/blob/main/06-source/DimDate.xlsx",
    #"dim_product": "https://github.com/GradovMikhail/dwh-analytics-portfolio/blob/main/06-source/DimProduct.xlsx",
    #"dim_region": "https://github.com/GradovMikhail/dwh-analytics-portfolio/blob/main/06-source/DimRegion.xlsx",
    #"dim_user": "https://github.com/GradovMikhail/dwh-analytics-portfolio/blob/main/06-source/DimUser.xlsx",
    #"fact_events": "https://github.com/GradovMikhail/dwh-analytics-portfolio/blob/main/06-source/FactEvents.xlsx",
    #"fact_opex": "https://github.com/GradovMikhail/dwh-analytics-portfolio/blob/main/06-source/FactOpex.xlsx",
    #"fact_order_items": "https://github.com/GradovMikhail/dwh-analytics-portfolio/blob/main/06-source/FactOrderItems.xlsx",
    #"fact_payment": "https://github.com/GradovMikhail/dwh-analytics-portfolio/blob/main/06-source/FactPayments.xlsx",
    #"fact_plan": "https://github.com/GradovMikhail/dwh-analytics-portfolio/blob/main/06-source/FactPlan.xlsx",
    #"fact_returns": "https://github.com/GradovMikhail/dwh-analytics-portfolio/blob/main/06-source/FactReturns.xlsx",
}


@dag(
    dag_id="github_excel_to_postgres",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 2},
    tags=["excel", "postgres"],
)
def etl():

    @task
    def download(url: str, table: str) -> str:
        """Скачивает Excel в /tmp и возвращает локальный путь."""
        r = requests.get(url, timeout=60)
        r.raise_for_status()

        path = f"/tmp/{table}.xlsx"
        with open(path, "wb") as f:
            f.write(r.content)

        print(f"{table}: downloaded {len(r.content)} bytes → {path}")
        return path

    @task
    def load(path: str, table: str) -> int:
        """Читает Excel и загружает в Postgres (создаёт таблицу автоматически)."""
        df = pd.read_excel(path)

        hook = PostgresHook(postgres_conn_id=CONN_ID)
        engine = hook.get_sqlalchemy_engine()

        df.to_sql(
            name=table,
            con=engine,
            if_exists="replace",
            index=False,
            method="multi",
            chunksize=1000,
        )
        print(f"{table}: loaded {len(df)} rows")
        return len(df)

    # Для каждого файла — две задачи: download + load
    for table, url in FILES.items():
        path = download.override(task_id=f"download_{table}")(url, table)
        load.override(task_id=f"load_{table}")(path, table)


etl()

#ERROR - Failed to execute job 1295 for task load_dim_channel (Excel file format cannot be determined, you must specify an engine manually.; 278)
