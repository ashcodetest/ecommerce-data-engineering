
from pathlib import Path
from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parents[2]

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("CheckPayments")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    payments_path = PROJECT_ROOT / "data" / "silver" / "payments"

    df = spark.read.parquet(str(payments_path))

    print("\nPAYMENTS COLUMNS:", df.columns)

    print("\nPAYMENTS SCHEMA:")
    df.printSchema()

    print("\nSAMPLE PAYMENT RECORDS:")
    df.show(5, truncate=False)

finally:
    spark.stop()
