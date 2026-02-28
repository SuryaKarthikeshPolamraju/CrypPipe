import requests
import pandas as pd

url = "https://api.coingecko.com/api/v3/coins/markets"

params = {
    "vs_currency": "usd",
    
}

response = requests.get(url, params=params)
response.raise_for_status()

data = response.json()
df = pd.DataFrame(data)

print(df)