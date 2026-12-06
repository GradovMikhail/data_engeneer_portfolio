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

-------------------------------------------------------------------

from __future__ import annotations

from datetime import datetime, timedelta

import pandas as pd
import psycopg2 as pg2  # type: ignore
import requests
from airflow.models.dag import DAG  # type: ignore
from airflow.operators.python import PythonOperator  # type: ignore
from psycopg2.extras import execute_values  # type: ignore


# ═══════════════════════════════════════════════════════════════════
#  ⚠️ Проверьте строку подключения (у вас была такая)
# ═══════════════════════════════════════════════════════════════════
DB_URI = "postgresql://airflow:airflow@172.17.0.1:5432/dwh"


# ═══════════════════════════════════════════════════════════════════
#  ⚠️ Раскомментируйте нужные файлы (сейчас активен только dim_channel)
#  Все ссылки должны быть Raw: raw.githubusercontent.com, без /blob/
# ═══════════════════════════════════════════════════════════════════
FILES = {
    "dim_channel": "https://raw.githubusercontent.com/GradovMikhail/dwh-analytics-portfolio/main/06-source/DimChannel.xlsx",
    # "dim_date":        "https://raw.githubusercontent.com/GradovMikhail/dwh-analytics-portfolio/main/06-source/DimDate.xlsx",
    # "dim_product":     "https://raw.githubusercontent.com/GradovMikhail/dwh-analytics-portfolio/main/06-source/DimProduct.xlsx",
    # "dim_region":      "https://raw.githubusercontent.com/GradovMikhail/dwh-analytics-portfolio/main/06-source/DimRegion.xlsx",
    # "dim_user":        "https://raw.githubusercontent.com/GradovMikhail/dwh-analytics-portfolio/main/06-source/DimUser.xlsx",
    # "fact_events":     "https://raw.githubusercontent.com/GradovMikhail/dwh-analytics-portfolio/main/06-source/FactEvents.xlsx",
    # "fact_opex":       "https://raw.githubusercontent.com/GradovMikhail/dwh-analytics-portfolio/main/06-source/FactOpex.xlsx",
    # "fact_order_items":"https://raw.githubusercontent.com/GradovMikhail/dwh-analytics-portfolio/main/06-source/FactOrderItems.xlsx",
    # "fact_payment":    "https://raw.githubusercontent.com/GradovMikhail/dwh-analytics-portfolio/main/06-source/FactPayments.xlsx",
    # "fact_plan":       "https://raw.githubusercontent.com/GradovMikhail/dwh-analytics-portfolio/main/06-source/FactPlan.xlsx",
    # "fact_returns":    "https://raw.githubusercontent.com/GradovMikhail/dwh-analytics-portfolio/main/06-source/FactReturns.xlsx",
}


# Типы pandas → типы Postgres (для автосоздания таблицы)
PG_TYPE = {
    "int64": "BIGINT",
    "int32": "INTEGER",
    "float64": "DOUBLE PRECISION",
    "float32": "REAL",
    "object": "TEXT",
    "string": "TEXT",
    "bool": "BOOLEAN",
    "datetime64[ns]": "TIMESTAMP",
    "datetime64[ns, UTC]": "TIMESTAMPTZ",
}


def download_excel(table: str, url: str) -> str:
    """Скачивает .xlsx из GitHub, проверяет, что это реально Excel, кладёт в /tmp."""
    r = requests.get(url, timeout=60)
    r.raise_for_status()

    head = r.content[:16]
    if head[:5].lower() in (b"<!doc", b"<html") or b"<htm" in head.lower():
        raise ValueError(f"{table}: URL вернул HTML, а не файл. Проверьте Raw-ссылку: {url}")
    if head[:7] == b"version":
        raise ValueError(f"{table}: Git LFS-указатель вместо файла")
    if not r.content:
        raise ValueError(f"{table}: пустой ответ (0 байт)")
    if head[:4] != b"PK\x03\x04":
        raise ValueError(f"{table}: ожидался .xlsx, получено {head[:4].hex()}")

    path = f"/tmp/{table}.xlsx"
    with open(path, "wb") as f:
        f.write(r.content)

    print(f"{table}: downloaded {len(r.content)} bytes → {path}")
    return path


def load_to_postgres(table: str, path: str) -> int:
    """Читает Excel, (пере)создаёт таблицу по dtypes, загружает через execute_values."""
    # ⚠️ path — строка-путь, а НЕ байты. BytesIO(path) — ошибка из прошлого кода.
    df = pd.read_excel(path, engine="openpyxl")

    # NaN из Excel → None, иначе psycopg2 запишет 'nan' в числовые/TEXT колонки
    df = df.where(pd.notna(df), None)

    if df.empty:
        print(f"{table}: пустой файл — нечего грузить")
        return 0

    cols = list(df.columns)
    values = [tuple(row) for row in df.itertuples(index=False, name=None)]

    with pg2.connect(DB_URI) as conn, conn.cursor() as cur:
        try:
            # Для справочников: полная перезагрузка (DROP + CREATE)
            cur.execute(f"DROP TABLE IF EXISTS {table} CASCADE;")

            col_defs = ", ".join(
                f'"{c}" {PG_TYPE.get(str(df[c].dtype), "TEXT")}' for c in cols
            )
            cur.execute(f'CREATE TABLE {table} ({col_defs});')

            execute_values(
                cur,
                f'INSERT INTO {table} ({", ".join(f"""\"{c}\"""" for c in cols)}) VALUES %s',
                values,
                page_size=1000,
            )
            loaded = cur.rowcount
            conn.commit()
            print(f"{table}: loaded {loaded} rows")
            return loaded
        except Exception:
            conn.rollback()
            raise


with DAG(
    "my_dag",
    default_args={
        "owner": "Mikhail Gradov",
        "depends_on_past": False,
        "email": ["mikhail.n.gradov@gmail.com"],
        "email_on_failure": False,
        "email_on_retry": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    description="Load Excel from GitHub to Postgres",
    schedule=timedelta(days=1),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["my_dag", "excel"],
) as dag:

    for table, url in FILES.items():
        download = PythonOperator(
            task_id=f"download_{table}",
            python_callable=download_excel,
            op_kwargs={"table": table, "url": url},
        )
        load = PythonOperator(
            task_id=f"load_{table}",
            python_callable=load_to_postgres,
            op_kwargs={"table": table, "path": f"/tmp/{table}.xlsx"},
        )
        download >> load
