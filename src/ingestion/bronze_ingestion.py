
import csv
import json
from pathlib import Path
from datetime import datetime, timezone

# Project directory
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Source and destination directories
RAW_DIR = PROJECT_ROOT / "data" / "raw"
BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"

BRONZE_DIR.mkdir(parents=True, exist_ok=True)

# Source datasets
FILES = [
    "customers.csv",
    "products.csv",
    "orders.csv",
    "order_items.csv",
    "payments.csv"
]


def ingest_csv(filename):

    source_file = RAW_DIR / filename

    if not source_file.exists():
        print(f"File not found: {filename}")
        return

    print(f"\nProcessing: {filename}")

    with source_file.open(
        "r",
        newline="",
        encoding="utf-8"
    ) as file:

        reader = csv.DictReader(file)
        records = list(reader)

    # Add ingestion metadata
    ingestion_time = datetime.now(
        timezone.utc
    ).isoformat()

    bronze_records = []

    for record in records:

        bronze_record = {
            "data": record,
            "ingestion_timestamp": ingestion_time,
            "source_file": filename
        }

        bronze_records.append(bronze_record)

    # Save as JSON Lines
    output_file = BRONZE_DIR / (
        filename.replace(".csv", ".json")
    )

    with output_file.open(
        "w",
        encoding="utf-8"
    ) as file:

        for record in bronze_records:
            file.write(
                json.dumps(record) + "\n"
            )

    print(f"Rows ingested: {len(bronze_records)}")
    print(f"Saved to: {output_file}")


def run_bronze_pipeline():

    print("Starting Bronze ingestion pipeline")

    for filename in FILES:
        ingest_csv(filename)

    print("\nBronze ingestion completed!")


if __name__ == "__main__":
    run_bronze_pipeline()
