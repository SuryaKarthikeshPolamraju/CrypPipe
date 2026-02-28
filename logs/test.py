import requests
import pandas as pd
from sqlalchemy import create_engine, text

url = "https://api.coingecko.com/api/v3/coins/markets"
params = {
    "vs_currency": "usd",
    
}
response = requests.get(url, params=params)
response.raise_for_status()
data = response.json()

from sqlalchemy import create_engine, text

engine = create_engine(
    "postgresql+psycopg2://airflow:airflow@localhost:5432/airflow"
)

insert_query = text("""
    INSERT INTO crypto.crypto_market
    (id, symbol, name, current_price, total_volume, high_24h, low_24h)
    VALUES
    (:id, :symbol, :name, :current_price, :total_volume, :high_24h, :low_24h)
    ON CONFLICT (id) DO UPDATE
    SET
        current_price = EXCLUDED.current_price,
        total_volume = EXCLUDED.total_volume,
        high_24h = EXCLUDED.high_24h,
        low_24h = EXCLUDED.low_24h,
        created_at = CURRENT_TIMESTAMP;
""")

with engine.begin() as connection:
    for i in data:
        connection.execute(insert_query, {
            "id": i["id"],
            "symbol": i["symbol"],
            "name": i["name"],
            "current_price": i["current_price"],
            "total_volume": i["total_volume"],
            "high_24h": i["high_24h"],
            "low_24h": i["low_24h"],
        })