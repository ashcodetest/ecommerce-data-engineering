
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# --------------------------------------------------
# 1. PROJECT PATHS
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SILVER_PATH = PROJECT_ROOT / "data" / "silver"
GOLD_PATH = PROJECT_ROOT / "data" / "gold"


# --------------------------------------------------
# 2. START SPARK
# --------------------------------------------------

def create_spark_session():

    spark = (
        SparkSession.builder
        .appName("Ecommerce_Gold_Transformation")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


# --------------------------------------------------
# 3. READ SILVER DATA
# --------------------------------------------------

def read_silver_table(spark, table_name):

    path = SILVER_PATH / table_name

    if not path.exists():
        raise FileNotFoundError(
            f"Silver dataset not found: {path}\n"
            "Please complete the Silver pipeline first."
        )

    return spark.read.parquet(str(path))


# --------------------------------------------------
# 4. HELPER FUNCTIONS
# --------------------------------------------------

def get_column(df, possible_names, alias, required=False):

    for name in possible_names:

        if name in df.columns:
            return F.col(name).alias(alias)

    if required:
        raise ValueError(
            f"Required column not found for '{alias}'. "
            f"Expected one of: {possible_names}. "
            f"Available columns: {df.columns}"
        )

    return F.lit(None).alias(alias)


# --------------------------------------------------
# 5. CUSTOMER DIMENSION
# --------------------------------------------------

def create_dim_customer(customers):

    dim_customer = customers.select(

        get_column(
            customers,
            ["customer_id"],
            "customer_id",
            required=True
        ),

        get_column(
            customers,
            ["first_name", "customer_name", "name"],
            "customer_name"
        ),

        get_column(
            customers,
            ["last_name"],
            "last_name"
        ),

        get_column(
            customers,
            ["email"],
            "email"
        ),

        get_column(
            customers,
            ["city"],
            "city"
        )

        # get_column(
        #     customers,
        #     ["country"],
        #     "country"
        # )

    ).dropDuplicates(["customer_id"])

    return dim_customer


# --------------------------------------------------
# 6. PRODUCT DIMENSION
# --------------------------------------------------

def create_dim_product(products):

    dim_product = products.select(

        get_column(
            products,
            ["product_id"],
            "product_id",
            required=True
        ),

        get_column(
            products,
            ["product_name", "name", "title"],
            "product_name"
        ),

        get_column(
            products,
            ["category", "product_category"],
            "category"
        ),

        get_column(
            products,
            ["price", "unit_price"],
            "price"
        )

    ).dropDuplicates(["product_id"])

    return dim_product


# --------------------------------------------------
# 7. DATE DIMENSION
# --------------------------------------------------

def create_dim_date(orders, payments):

    order_dates = orders.select(
        F.to_date(F.col("order_date")).alias("date")
    ) if "order_date" in orders.columns else None

    payment_date_column = None

    for name in ["payment_date", "transaction_date", "created_at"]:
        if name in payments.columns:
            payment_date_column = name
            break

    payment_dates = (
        payments.select(
            F.to_date(F.col(payment_date_column)).alias("date")
        )
        if payment_date_column
        else None
    )

    date_frames = []

    if order_dates is not None:
        date_frames.append(order_dates)

    if payment_dates is not None:
        date_frames.append(payment_dates)

    if not date_frames:
        raise ValueError(
            "No usable order_date or payment date column found."
        )

    all_dates = date_frames[0]

    for frame in date_frames[1:]:
        all_dates = all_dates.unionByName(frame)

    dim_date = (
        all_dates
        .filter(F.col("date").isNotNull())
        .distinct()
        .withColumn(
            "date_id",
            F.date_format("date", "yyyyMMdd").cast("integer")
        )
        .withColumn("year", F.year("date"))
        .withColumn("month", F.month("date"))
        .withColumn("day", F.dayofmonth("date"))
        .withColumn("quarter", F.quarter("date"))
        .withColumn("month_name", F.date_format("date", "MMMM"))
        .withColumn("day_name", F.date_format("date", "EEEE"))
        .select(
            "date_id",
            "date",
            "year",
            "quarter",
            "month",
            "month_name",
            "day",
            "day_name"
        )
    )

    return dim_date


# --------------------------------------------------
# 8. SALES FACT TABLE
# --------------------------------------------------

def create_fact_sales(orders, order_items):

    required_order_columns = ["order_id", "customer_id", "order_date"]

    for column in required_order_columns:
        if column not in orders.columns:
            raise ValueError(
                f"Orders table is missing required column: {column}"
            )

    for column in ["order_id", "order_item_id", "product_id"]:
        if column not in order_items.columns:
            raise ValueError(
                f"Order items table is missing required column: {column}"
            )

    quantity_column = next(
        (c for c in ["quantity", "qty"] if c in order_items.columns),
        None
    )

    price_column = next(
        (c for c in ["unit_price", "price"] if c in order_items.columns),
        None
    )

    if quantity_column is None or price_column is None:
        raise ValueError(
            "Order items must contain quantity/qty and unit_price/price."
        )

    order_data = orders.select(
        "order_id",
        "customer_id",
        F.to_date("order_date").alias("order_date")
    )

    item_data = order_items.select(
        "order_id",
        "order_item_id",
        "product_id",
        F.col(quantity_column).cast("integer").alias("quantity"),
        F.col(price_column).cast("decimal(12,2)").alias("unit_price")
    )

    fact_sales = (
        item_data
        .join(order_data, on="order_id", how="inner")
        .withColumn(
            "sales_amount",
            F.round(
                F.col("quantity") * F.col("unit_price"),
                2
            )
        )
        .withColumn(
            "date_id",
            F.date_format("order_date", "yyyyMMdd").cast("integer")
        )
        .select(
            "order_item_id",
            "order_id",
            "customer_id",
            "product_id",
            "date_id",
            "order_date",
            "quantity",
            "unit_price",
            "sales_amount"
        )
    )

    return fact_sales


# --------------------------------------------------
# 9. PAYMENT FACT TABLE
# --------------------------------------------------

# def create_fact_payments(payments):

#     required_columns = ["payment_id", "order_id"]

#     for column in required_columns:
#         if column not in payments.columns:
#             raise ValueError(
#                 f"Payments table is missing required column: {column}"
#             )

#     amount_column = next(
#         (
#             c for c in ["amount", "payment_amount", "total_amount"]
#             if c in payments.columns
#         ),
#         None
#     )

#     date_column = next(
#         (
#             c for c in ["payment_date", "transaction_date", "created_at"]
#             if c in payments.columns
#         ),
#         None
#     )

#     if amount_column is None:
#         raise ValueError(
#             "Payments table must contain amount or payment_amount."
#         )

#     payment_date = (
#         F.to_date(F.col(date_column))
#         if date_column
#         else F.lit(None).cast("date")
#     )

#     fact_payments = payments.select(
#         F.col("payment_id"),
#         F.col("order_id"),
#         F.col(amount_column).cast("decimal(12,2)").alias("payment_amount"),
#         payment_date.alias("payment_date"),
#         get_column(
#             payments,
#             ["payment_method", "method"],
#             "payment_method"
#         ),
#         get_column(
#             payments,
#             ["payment_status", "status"],
#             "payment_status"
#         )
#     ).withColumn(
#         "date_id",
#         F.date_format("payment_date", "yyyyMMdd").cast("integer")
#     )

#     return fact_payments

#replced with another 
def create_fact_payments(payments):

    payments = payments.withColumn(
        "payment_date",
        F.to_date(F.col("ingestion_timestamp"))
    )

    payments = payments.withColumn(
        "date_id",
        F.date_format(
            F.col("payment_date"), "yyyyMMdd"
        ).cast("integer")
    )

    fact_payments = payments.select(
        "payment_id",
        "order_id",
        F.col("amount").cast("decimal(12,2)").alias("payment_amount"),
        "payment_date",
        "payment_method",
        "payment_status",
        "date_id"
    )

    return fact_payments


# --------------------------------------------------
# 10. SAVE GOLD TABLES
# --------------------------------------------------

def save_gold_table(df, table_name):

    output_path = GOLD_PATH / table_name

    (
        df.write
        .mode("overwrite")
        .parquet(str(output_path))
    )

    print(f"Saved Gold table: {table_name}")


# --------------------------------------------------
# 11. RUN GOLD PIPELINE
# --------------------------------------------------

def run_gold_pipeline():

    spark = create_spark_session()

    try:

        print("\nReading Silver datasets...")

        customers = read_silver_table(spark, "customers")
        products = read_silver_table(spark, "products")
        orders = read_silver_table(spark, "orders")
        order_items = read_silver_table(spark, "order_items")
        payments = read_silver_table(spark, "payments")

        print("\nCreating dimension tables...")

        dim_customer = create_dim_customer(customers)
        dim_product = create_dim_product(products)
        dim_date = create_dim_date(orders, payments)

        print("\nCreating fact tables...")

        fact_sales = create_fact_sales(orders, order_items)
        fact_payments = create_fact_payments(payments)

        print("\nSaving Gold tables...")

        save_gold_table(dim_customer, "dim_customer")
        save_gold_table(dim_product, "dim_product")
        save_gold_table(dim_date, "dim_date")
        save_gold_table(fact_sales, "fact_sales")
        save_gold_table(fact_payments, "fact_payments")

        print("\nGold pipeline completed!")

        print("\nGold table record counts:")

        for name, df in [
            ("dim_customer", dim_customer),
            ("dim_product", dim_product),
            ("dim_date", dim_date),
            ("fact_sales", fact_sales),
            ("fact_payments", fact_payments)
        ]:

            print(f"{name}: {df.count()} records")

    finally:
        spark.stop()


# if __name__ == "__main__":
#     run_gold_pipeline()

#     # # Optional: Upload Gold data to AWS S3
#     # from src.cloud.s3_uploader import upload_gold_to_s3

#     # upload_gold_to_s3()

#     import sys
#     from pathlib import Path

#     PROJECT_ROOT = Path(__file__).resolve().parents[2]
#     sys.path.insert(0, str(PROJECT_ROOT))

#     from cloud.s3_uploader import upload_gold_to_s3
#     upload_gold_to_s3()

if __name__ == "__main__":
    run_gold_pipeline()

    # Optional: Upload Gold data to AWS S3
    import importlib.util
    from pathlib import Path

    uploader_path = (
        Path(__file__).resolve().parents[1]
        / "cloud"
        / "s3_uploader.py"
    )

    spec = importlib.util.spec_from_file_location(
        "s3_uploader", uploader_path
    )
    uploader = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(uploader)

    uploader.upload_gold_to_s3()
