from pyspark.sql import SparkSession, functions as F
import requests
import json
import duckdb

spark = SparkSession.builder.appName("ELT Pipeline").getOrCreate()

# 1. Extract -> Load(Raw Layer)
url = "https://jsonplaceholder.typicode.com/users"
response = requests.get(url)
data = response.json()

with open("users.json", "w") as file:
    json.dump(data, file)

raw_data = spark.read.json("users.json")
raw_data.write.mode("overwrite").json("/tmp/RAW_users")

# 2. Transform (Staging Layer)
stage_data = (raw_data.select(F.col("id").alias("user_id"),
                              F.col("address.city").alias("city"),
                              F.col("address.zipcode").alias("zipcode"),
                              "name",
                              "email"))
stage_data.write.mode("overwrite").parquet("/tmp/STAGE_users_clean")

# 3. Curated Layer - Simple Aggregation
curated_data = (stage_data.groupBy("city")
                          .count()
                          .withColumnRenamed("count", "user_count"))

curated_data.write.mode("overwrite").parquet("/tmp/CURATED_city_user_counts")

# 4. Analytics layer - Load to DuckDB for querying
connection = duckdb.connect()
result = (connection.execute("""SELECT city, user_count FROM '/tmp/CURATED_city_user_counts/*.parquet' ORDER BY user_count DESC""")
                    .fetchdf())
print(result.head())



