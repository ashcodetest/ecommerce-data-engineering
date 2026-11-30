
import os
from pathlib import Path

import boto3
from botocore.exceptions import BotoCoreError, ClientError


# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]
GOLD_PATH = PROJECT_ROOT / "data" / "gold"

# AWS configuration
BUCKET_NAME = os.getenv(
    "S3_BUCKET_NAME",
    "ecommerce-gold-data-2026-1127"
)
AWS_REGION = os.getenv("AWS_REGION", "ap-southeast-2")


def upload_gold_to_s3():

    print("\n========== OPTIONAL S3 UPLOAD ==========")

    # Always retain local Gold data
    if not GOLD_PATH.exists():
        print("WARNING: Local Gold folder not found.")
        print("Skipping S3 upload.")
        return False

    try:
        session = boto3.Session(region_name=AWS_REGION)

        if session.get_credentials() is None:
            print("WARNING: AWS credentials not configured.")
            print("Local Gold data is safe. Skipping upload.")
            return False

        s3 = session.client("s3")

        # Check whether the bucket is accessible
        s3.head_bucket(Bucket=BUCKET_NAME)

        uploaded_count = 0

        # Upload only Spark data part files
        for file_path in GOLD_PATH.rglob("part-*"):

            if not file_path.is_file():
                continue

            relative_path = file_path.relative_to(GOLD_PATH)

            s3_key = f"gold/{relative_path.as_posix()}"

            s3.upload_file(
                str(file_path),
                BUCKET_NAME,
                s3_key
            )

            uploaded_count += 1
            print(f"Uploaded: {s3_key}")

        if uploaded_count == 0:
            print("WARNING: No Parquet part files found.")
            return False

        print(f"\nSUCCESS: {uploaded_count} files uploaded to S3.")
        return True

    except Exception as error:
        print("\nWARNING: S3 upload could not be completed.")
        print(f"Reason: {error}")
        print("Your local Gold data remains untouched.")
        print("Continuing with local storage.")
        return False


if __name__ == "__main__":
    upload_gold_to_s3()
