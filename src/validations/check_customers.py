from pathlib import Path
from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parents[2]

spark = SparkSession.builder \
    .appName("Check Silver Customers") \
    .getOrCreate()

customers_path = PROJECT_ROOT / "data" / "silver" / "customers"

df = spark.read.parquet(str(customers_path))

print("CUSTOMER COLUMNS:", df.columns)
df.printSchema()
df.show(5, truncate=False)

spark.stop()