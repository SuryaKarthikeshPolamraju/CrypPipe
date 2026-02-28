from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import pandas as pd
from sqlalchemy import create_engine


# ---------- EXTRACT ----------
def extract_crypto():
    url = "https://api.coingecko.com/api/v3/coins/markets"
    params = {
        "vs_currency": "usd",
        "ids": "bitcoin,ethereum,solana,cardano"
    }

    response = requests.get(url, params=params)
    response.raise_for_status()

    data = response.json()
    df = pd.DataFrame(data)

    df.to_csv("/opt/airflow/data/crypto_raw.csv", index=False)


# ---------- TRANSFORM ----------
def transform_crypto():
    df = pd.read_csv("/opt/airflow/data/crypto_raw.csv")

    df = df[[
        "id", "symbol", "current_price",
        "market_cap", "total_volume",
        "high_24h", "low_24h", "last_updated"
    ]]

    df.rename(columns={
        "id": "coin",
        "current_price": "price_usd",
        "last_updated": "timestamp"
    }, inplace=True)

    df.to_csv("/opt/airflow/data/crypto_clean.csv", index=False)


# ---------- LOAD ----------
def load_crypto():
    engine = create_engine(
        "postgresql+psycopg2://airflow:airflow@postgres/airflow"
    )

    df = pd.read_csv("/opt/airflow/data/crypto_clean.csv")

    df.to_sql("crypto_prices", engine, if_exists="append", index=False)


# ---------- DAG ----------
default_args = {
    "retries": 3,
    "retry_delay": timedelta(seconds=10)
}

with DAG(
    dag_id="crypto_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule_interval="* * * * *",   # runs every minute
    catchup=False,
    max_active_runs=1,
    default_args=default_args
):

    extract = PythonOperator(
        task_id="extract",
        python_callable=extract_crypto
    )

    transform = PythonOperator(
        task_id="transform",
        python_callable=transform_crypto
    )

    load = PythonOperator(
        task_id="load",
        python_callable=load_crypto
    )

    extract >> transform >> load
