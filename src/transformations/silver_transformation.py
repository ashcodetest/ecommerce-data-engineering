
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    lower,
    when,
    lit,
    count,
    current_timestamp
)

# --------------------------------------------------
# 1. PROJECT PATHS
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"
SILVER_DIR = PROJECT_ROOT / "data" / "silver"

SILVER_DIR.mkdir(parents=True, exist_ok=True)


# --------------------------------------------------
# 2. CREATE SPARK SESSION
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("Ecommerce_Silver_Transformation")
    .master("local[*]")
    # .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.shuffle.partitions", "4") \
    .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# --------------------------------------------------
# 3. DATASET CONFIGURATION
# --------------------------------------------------

DATASETS = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "payments": "payment_id"
}


# --------------------------------------------------
# 4. DATA TYPE CONVERSION
# --------------------------------------------------

INTEGER_COLUMNS = [
    "customer_id",
    "product_id",
    "order_id",
    "order_item_id",
    "payment_id",
    "quantity"
]

DECIMAL_COLUMNS = [
    "price",
    "unit_price",
    "total_amount",
    "amount"
]


def convert_data_types(df):

    for column_name in df.columns:

        if column_name in INTEGER_COLUMNS:
            df = df.withColumn(
                column_name,
                col(column_name).cast("integer")
            )

        elif column_name in DECIMAL_COLUMNS:
            df = df.withColumn(
                column_name,
                col(column_name).cast("decimal(12,2)")
            )

    return df


# --------------------------------------------------
# 5. CLEAN DATA
# --------------------------------------------------

def clean_data(df, dataset_name, primary_key):

    print(f"\nCleaning dataset: {dataset_name}")

    # Remove extra spaces from string columns
    for column_name, data_type in df.dtypes:

        if data_type == "string":
            df = df.withColumn(
                column_name,
                trim(col(column_name))
            )

    # Normalize customer emails
    if dataset_name == "customers":

        df = df.withColumn(
            "email",
            lower(col("email"))
        )

        # Flag missing emails without deleting customers
        df = df.withColumn(
            "email_is_missing",
            when(
                col("email").isNull() | (col("email") == ""),
                True
            ).otherwise(False)
        )

    # Convert data types
    df = convert_data_types(df)

    # Remove records without a primary key
    df = df.filter(
        col(primary_key).isNotNull()
    )

    # Remove duplicate records based on primary key
    df = df.dropDuplicates([primary_key])

    # Add Silver processing metadata
    df = df.withColumn(
        "silver_processed_timestamp",
        current_timestamp()
    )

    return df


# --------------------------------------------------
# 6. BRONZE TO SILVER PIPELINE
# --------------------------------------------------

def run_silver_pipeline():

    print("\nStarting Silver Transformation Pipeline")

    for dataset_name, primary_key in DATASETS.items():

        input_file = BRONZE_DIR / f"{dataset_name}.json"

        output_path = SILVER_DIR / dataset_name

        print("\n--------------------------------")
        print(f"Processing: {dataset_name}")
        print("--------------------------------")

        if not input_file.exists():
            print(f"ERROR: File not found: {input_file}")
            continue

        # Read Bronze JSON Lines
        bronze_df = spark.read.json(str(input_file))

        # Extract original source data
        df = bronze_df.select(
            "data.*",
            "ingestion_timestamp",
            "source_file"
        )

        # Count records before cleaning
        before_count = df.count()

        # Apply cleaning transformations
        silver_df = clean_data(
            df,
            dataset_name,
            primary_key
        )

        # Count records after cleaning
        after_count = silver_df.count()

        # Display cleaned data
        print(f"Records before cleaning: {before_count}")
        print(f"Records after cleaning: {after_count}")
        print(f"Records removed: {before_count - after_count}")

        silver_df.printSchema()
        silver_df.show(5, truncate=False)

        # Save as Parquet
        silver_df.write \
            .mode("overwrite") \
            .parquet(str(output_path))

        print(f"Silver data saved: {output_path}")

    print("\nSilver Transformation Completed Successfully!")


# --------------------------------------------------
# 7. EXECUTE PIPELINE
# --------------------------------------------------

if __name__ == "__main__":

    try:
        run_silver_pipeline()

    finally:
        spark.stop()
