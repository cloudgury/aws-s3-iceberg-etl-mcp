#!/bin/bash

# Script to create or update Glue ETL job for Firmographics processing
# Usage: ./create-glue-job.sh [environment] [region]

set -e

# Default values
ENVIRONMENT=${1:-dev}
REGION=${2:-us-east-1}
PROJECT_NAME="s3-tables-etl-poc"
JOB_NAME="${PROJECT_NAME}-etl-${ENVIRONMENT}"
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
S3_BUCKET_ARTIFACTS="s3://dbt-iceberg-artifacts-${ACCOUNT_ID}"
S3_PARQUET_BUCKET="s3://etl-iceberg-${ACCOUNT_ID}-store-poc"


# Runtime configuration values (matching deploy.sh and CloudFormation)
DATABASE_NAMESPACE="etldb_${ENVIRONMENT}"
TABLE_NAME="poc_main_${ENVIRONMENT}"
S3_TABLES_BUCKET_NAME="${PROJECT_NAME}-iceberg-${ENVIRONMENT}-${ACCOUNT_ID}"
S3_TABLES_BUCKET_ARN="arn:aws:s3tables:${REGION}:${ACCOUNT_ID}:bucket/${S3_TABLES_BUCKET_NAME}"

# Get the Glue role ARN from CloudFormation stack
STACK_NAME="${PROJECT_NAME}-${ENVIRONMENT}"
GLUE_ROLE_ARN=$(aws cloudformation describe-stacks \
    --stack-name "$STACK_NAME" \
    --region "$REGION" \
    --query 'Stacks[0].Outputs[?OutputKey==`GlueExecutionRoleArn`].OutputValue' \
    --output text)

if [ -z "$GLUE_ROLE_ARN" ]; then
    echo "Error: Could not retrieve Glue role ARN from stack $STACK_NAME"
    exit 1
fi

# Skip namespace creation since it was created separately
echo "Skipping namespace check (assuming namespace exists from create-namespace.sh)..."
echo "✓ Namespace '$DATABASE_NAMESPACE' assumed to exist"

# Namespace creation is handled separately by create-namespace.sh

# Check if main ETL job exists
JOB_EXISTS=$(aws glue get-job --job-name "$JOB_NAME" --region "$REGION" 2>/dev/null && echo "EXISTS" || echo "NOT_EXISTS")

if [ "$JOB_EXISTS" = "EXISTS" ]; then
    echo "Updating existing Glue job: $JOB_NAME"
    MAIN_OPERATION="UPDATE"
    
    # Show current job configuration
    echo "Current job configuration:"
    aws glue get-job --job-name "$JOB_NAME" --region "$REGION" \
        --query 'Job.{Role:Role,GlueVersion:GlueVersion,WorkerType:WorkerType,NumberOfWorkers:NumberOfWorkers,Timeout:Timeout}' \
        --output table 2>/dev/null || echo "Could not retrieve current job details"
else
    echo "Creating new Glue job: $JOB_NAME"
    MAIN_OPERATION="CREATE"
fi

echo "Using role: $GLUE_ROLE_ARN"
echo "Note: The CloudFormation template includes comprehensive IAM permissions for S3 Tables, S3 data access, and CloudWatch logging"

# Define job configuration
JOB_CONFIG='{
    "Name": "glueetl",
    "ScriptLocation": "'${S3_BUCKET_ARTIFACTS}'/glue-jobs/'${PROJECT_NAME}'/'${ENVIRONMENT}'/poc_etl_job.py",
    "PythonVersion": "3"
}'

DEFAULT_ARGS='{
    "--job-language": "python",
    "--job-bookmark-option": "job-bookmark-disable",
    "--enable-metrics": "true",
    "--enable-spark-ui": "true",
    "--spark-event-logs-path": "s3://aws-glue-assets-'${ACCOUNT_ID}'-'${REGION}'/sparkHistoryLogs/",
    "--enable-job-insights": "true",
    "--enable-observability-metrics": "true",
    "--extra-jars": "'${S3_BUCKET_ARTIFACTS}'/jars/iceberg-spark-runtime-0.13.2.jar,'${S3_BUCKET_ARTIFACTS}'/jars/s3-tables-catalog-for-iceberg-runtime-0.1.3.jar",
    "--conf": "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "--DATABASE_NAME": "'${DATABASE_NAMESPACE}'",
    "--TABLE_NAME": "'${TABLE_NAME}'",
    "--S3_TABLES_BUCKET_NAME": "'${S3_TABLES_BUCKET_NAME}'",
    "--S3_TABLES_BUCKET_ARN": "'${S3_TABLES_BUCKET_ARN}'"
}'



# Create or update the main ETL job
if [ "$MAIN_OPERATION" = "CREATE" ]; then
    aws glue create-job \
        --name "$JOB_NAME" \
        --role "$GLUE_ROLE_ARN" \
        --command "$JOB_CONFIG" \
        --glue-version "5.0" \
        --worker-type "G.2X" \
        --number-of-workers 4 \
        --timeout 60 \
        --max-retries 1 \
        --default-arguments "$DEFAULT_ARGS" \
        --execution-property '{
            "MaxConcurrentRuns": 1
        }' \
        --region "$REGION"
else
    aws glue update-job \
        --job-name "$JOB_NAME" \
        --job-update '{
            "Role": "'$GLUE_ROLE_ARN'",
            "Command": '$JOB_CONFIG',
            "GlueVersion": "5.0",
            "WorkerType": "G.2X",
            "NumberOfWorkers": 4,
            "Timeout": 60,
            "MaxRetries": 1,
            "DefaultArguments": '$DEFAULT_ARGS',
            "ExecutionProperty": {
                "MaxConcurrentRuns": 1
            }
        }' \
        --region "$REGION"
fi

if [ $? -eq 0 ]; then
    echo "✓ Glue job '$JOB_NAME' $MAIN_OPERATION completed successfully"
else
    echo "✗ Glue job '$JOB_NAME' $MAIN_OPERATION failed"
    exit 1
fi

# Note: Incremental processing is handled by the main ETL job using PROCESSING_MODE parameter
# No separate incremental processor job needed

echo ""
echo "=========================================="
echo "GLUE JOBS DEPLOYMENT COMPLETED!"
echo "=========================================="
echo ""
echo "Main ETL Job: $JOB_NAME ($MAIN_OPERATION)"
echo "  - Supports both FULL_LOAD and INCREMENTAL processing modes"
echo ""
echo "Job Configuration:"
echo "- Glue Version: 5.0"
echo "- Worker Type: G.2X"
echo "- Main Job Workers: 4 (scales based on processing mode)"
echo "- JAR Dependencies: Iceberg + S3 Tables runtime"
echo "- Database Namespace: $DATABASE_NAMESPACE"
echo "- Table Name: $TABLE_NAME"
echo "- S3 Tables Bucket: $S3_TABLES_BUCKET_NAME"
echo "- S3 Tables Bucket ARN: $S3_TABLES_BUCKET_ARN"
echo ""
echo "IMPORTANT: Spark configuration must be set in the Glue job script:"
echo "- spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
echo "- spark.sql.defaultCatalog=raw"
echo "- spark.sql.catalog.raw=org.apache.iceberg.spark.SparkCatalog"
echo "- spark.sql.catalog.raw.catalog-impl=software.amazon.s3tables.iceberg.S3TablesCatalog"
echo "- spark.sql.catalog.raw.warehouse=$S3_TABLES_BUCKET_ARN"
echo ""
echo "You can now run jobs using:"
echo ""
echo "# Full Load"
echo "aws glue start-job-run --job-name $JOB_NAME --arguments '{\"--SOURCE_S3_PATH\": \"${S3_PARQUET_BUCKET}/store/demo1_products.parquet\", \"--PROCESSING_MODE\": \"FULL_LOAD\"}' --region $REGION"
echo ""
echo "# Incremental Load"
echo "aws glue start-job-run --job-name $JOB_NAME --arguments '{\"--SOURCE_S3_PATH\": \"${S3_PARQUET_BUCKET}/store/demo400_products.parquet\", \"--PROCESSING_MODE\": \"INCREMENTAL\"}' --region $REGION"
echo ""
echo "To view job details:"
echo "aws glue get-job --job-name $JOB_NAME --region $REGION"
echo ""
echo "Uploading job script to S3..."
aws s3 cp ../jobs/poc_etl_job.py ${S3_BUCKET_ARTIFACTS}/glue-jobs/$PROJECT_NAME/$ENVIRONMENT/

if [ $? -eq 0 ]; then
    echo "✓ Job script uploaded successfully to S3"
else
    echo "✗ Failed to upload job script to S3"
    exit 1
fi

echo ""
echo "Available data files in ${S3_PARQUET_BUCKET}/store/:"
aws s3 ls ${S3_PARQUET_BUCKET}/store/ --region $REGION 2>/dev/null || echo "⚠️  No data files found or bucket not accessible. Run setup-s3-buckets.sh first."
echo ""
echo "To test the job after uploading the script:"
echo "aws glue start-job-run --job-name $JOB_NAME --arguments '{\"--SOURCE_S3_PATH\": \"${S3_PARQUET_BUCKET}/store/demo1_products.parquet\", \"--PROCESSING_MODE\": \"FULL_LOAD\"}' --region $REGION"