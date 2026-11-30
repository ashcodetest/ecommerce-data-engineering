# E-Commerce Data Engineering Pipeline

## Project Overview
An end-to-end e-commerce data engineering project built using Python, Pandas, PySpark, SQL, and AWS S3. The project transforms raw e-commerce data into analytics-ready datasets using the Medallion Architecture.

## Architecture
**Bronze → Silver → Gold → AWS S3**

- **Bronze:** Raw source data.
- **Silver:** Cleaned and transformed datasets.
- **Gold:** Analytics-ready dimension and fact tables.
- **AWS S3:** Cloud storage for Gold Parquet datasets.

## Technologies Used
- Python
- Pandas
- PySpark
- SQL
- Hadoop / Winutils
- AWS S3
- Boto3
- Parquet

## Gold Data Model

| Table | Records |
|---|---:|
| dim_customer | 100 |
| dim_product | 30 |
| dim_date | 174 |
| fact_sales | 660 |
| fact_payments | 250 |

## SQL Analytics
Five SQL analytics queries cover:
1. Total revenue and order metrics.
2. Monthly sales analysis.
3. Top-selling products.
4. Customer spending analysis.
5. Payment method and status analysis.

## Key Results
- Total orders: 250
- Total order items: 660
- Total units sold: 1,940
- Total revenue: 4,926,549.42
- Top product revenue: 280,342.24

## AWS S3 Integration
Gold Parquet datasets are uploaded to an AWS S3 bucket using Python and Boto3.

The upload is optional, and local Gold data is retained.

## How to Run
Activate the Python virtual environment, configure Hadoop environment variables, and run:

```bash
python src/transformations/silver_transformation.py
python src/transformations/gold_transformation.py
python src/validations/validate_gold.py
python src/analytics/run_sql_analytics.py
```

## Project Structure

```text
ecommerce-data-engineering/
├── data/
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── src/
│   ├── transformations/
│   ├── validations/
│   ├── analytics/
│   └── cloud/
├── sql/
├── README.md
└── requirements.txt
```

## Data Limitation
The source payment dataset does not contain an actual payment date. The Gold payment fact table currently derives its payment date from the ingestion timestamp. This is a documented limitation of the sample data.

## Future Enhancements
- Snowflake data warehouse integration
- Apache Airflow orchestration
- Power BI dashboards
- Automated data quality checks
