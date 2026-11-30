
import os
from pyspark.sql import SparkSession

# Initialize Spark
spark = SparkSession.builder \
    .appName("Ecommerce SQL Analytics") \
    .getOrCreate()

# Project paths
BASE_DIR = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "../..")
)

GOLD_DIR = os.path.join(BASE_DIR, "data", "gold")
SQL_DIR = os.path.join(BASE_DIR, "sql")

# Load Gold Parquet tables
tables = [
    "dim_customer",
    "dim_product",
    "dim_date",
    "fact_sales",
    "fact_payments"
]

for table in tables:
    path = os.path.join(GOLD_DIR, table)

    df = spark.read.parquet(path)
    df.createOrReplaceTempView(table)

    print(f"Loaded SQL view: {table}")

# Execute SQL files
sql_files = [
    "01_total_revenue.sql",
    "02_monthly_sales.sql",
    "03_top_products.sql",
    "04_customer_analysis.sql",
    "05_payment_analysis.sql"
]

for file in sql_files:
    print("\n" + "=" * 60)
    print(f"EXECUTING: {file}")
    print("=" * 60)

    file_path = os.path.join(SQL_DIR, file)

    with open(file_path, "r", encoding="utf-8") as f:
        query = f.read()

    result = spark.sql(query)
    result.show(20, truncate=False)

spark.stop()
print("\nSQL ANALYTICS COMPLETED!")
