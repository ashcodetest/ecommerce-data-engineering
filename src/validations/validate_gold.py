
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
GOLD_PATH = PROJECT_ROOT / "data" / "gold"


def main():

    spark = (
        SparkSession.builder
        .appName("Gold_Data_Validation")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    tables = [
        "dim_customer",
        "dim_product",
        "dim_date",
        "fact_sales",
        "fact_payments"
    ]

    try:
        print("\n========== GOLD DATA VALIDATION ==========")

        for table in tables:

            path = GOLD_PATH / table
            df = spark.read.parquet(str(path))

            print(f"\nTable: {table}")
            print(f"Records: {df.count()}")
            print(f"Columns: {df.columns}")

            print("Schema:")
            df.printSchema()

            print("Null values:")
            df.select([
                F.count(
                    F.when(F.col(c).isNull(), c)
                ).alias(c)
                for c in df.columns
            ]).show(truncate=False)

        print("\n========== VALIDATION COMPLETED ==========")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
