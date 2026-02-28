from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
from sqlalchemy import create_engine

RAW_PATH = "/opt/airflow/data/sales_raw.csv"
EXTRACTED = "/opt/airflow/data/extracted.csv"
CLEANED = "/opt/airflow/data/cleaned.csv"


def extract():
    df = pd.read_csv(RAW_PATH)
    df.to_csv(EXTRACTED, index=False)


def transform():
    df = pd.read_csv(EXTRACTED)

    # handle missing values
    df["amount"] = df["amount"].fillna(0)

    # fix invalid dates
    df["order_date"] = pd.to_datetime(df["order_date"], errors="coerce")

    # drop rows where date still invalid
    df = df.dropna(subset=["order_date"])

    df.to_csv(CLEANED, index=False)


def load():
    engine = create_engine(
        "postgresql+psycopg2://airflow:airflow@postgres/airflow"
    )

    df = pd.read_csv(CLEANED)
    df.to_sql("sales_clean", engine, if_exists="append", index=False)


with DAG(
    dag_id="sales_etl_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
) as dag:

    extract_task = PythonOperator(
        task_id="extract_data",
        python_callable=extract
    )

    transform_task = PythonOperator(
        task_id="transform_data",
        python_callable=transform
    )

    load_task = PythonOperator(
        task_id="load_data",
        python_callable=load
    )

    extract_task >> transform_task >> load_task
