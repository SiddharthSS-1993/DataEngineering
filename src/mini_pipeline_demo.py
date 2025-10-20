import requests
import pandas as pd
import duckdb

# 1. Ingest data from API
url="https://jsonplaceholder.typicode.com/users"
raw = requests.get(url).json()

# 2. Load into DataFrame
data = pd.DataFrame(raw)
print(data.head())

# 3 Transform - Select and Flatten
data = data[["id", "name", "email", "address"]]
data["city"] = data["address"].apply(lambda x: x['city'])
data = data.drop(columns=["address"])
print(data)

# Store as a parquet(Simulated DataLake)
data.to_parquet("users.parquet", index=False)

# Query with DuckDB(Simulated Warehouse)
connection = duckdb.connect()
result = (connection.execute("SELECT id, name, city FROM 'users.parquet' WHERE id <= 3")
                    .fetchdf())
print(result)
                 



