#!/bin/bash
# Sample commands to run the Glue jobs with S3 Tables

# Note: This configuration uses the 'raw' catalog for S3 Tables
# Database and table creation is handled automatically by the ETL job
# S3 Tables registration with Glue Data Catalog is also automatic

REGION=${2:-us-east-1}
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
S3_PARQUET_BUCKET="s3://etl-iceberg-${ACCOUNT_ID}-store-poc"
S3_TABLES_BUCKET_NAME="s3-tables-etl-poc-iceberg-dev-${ACCOUNT_ID}"
S3_TABLES_BUCKET_ARN="arn:aws:s3tables:${REGION}:${ACCOUNT_ID}:bucket/${S3_TABLES_BUCKET_NAME}"

# # Full Load Example
aws glue start-job-run \
    --job-name "s3-tables-etl-poc-etl-dev" \
    --arguments "{
        \"--SOURCE_S3_PATH\": \"${S3_PARQUET_BUCKET}/store/demo400_products.parquet\",
        \"--S3_TABLES_BUCKET_ARN\": \"${S3_TABLES_BUCKET_ARN}\",
        \"--DATABASE_NAME\": \"etldb_dev\",
        \"--TABLE_NAME\": \"poc_main_dev\",
        \"--PROCESSING_MODE\": \"FULL_LOAD\"
    }"

# Incremental Load Example
aws glue start-job-run \
    --job-name "s3-tables-etl-poc-etl-dev" \
    --arguments "{
        \"--SOURCE_S3_PATH\": \"${S3_PARQUET_BUCKET}/store/demo1_products.parquet\",
        \"--S3_TABLES_BUCKET_ARN\": \"${S3_TABLES_BUCKET_ARN}\",
        \"--DATABASE_NAME\": \"etldb_dev\",
        \"--TABLE_NAME\": \"poc_main_dev\",
        \"--PROCESSING_MODE\": \"INCREMENTAL\"
    }"
