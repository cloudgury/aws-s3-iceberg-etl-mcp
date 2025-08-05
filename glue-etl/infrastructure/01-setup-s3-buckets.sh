#!/bin/bash

# S3 Buckets Setup Script
# Creates required S3 buckets and uploads JAR dependencies
# Usage: ./setup-s3-buckets.sh [region]

set -e

# Default values
REGION=${1:-us-east-1}
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)

# Bucket names
ARTIFACTS_BUCKET="dbt-iceberg-artifacts-${ACCOUNT_ID}"
PARQUET_BUCKET="etl-iceberg-${ACCOUNT_ID}-store-poc"

# Paths
JARS_DIR="../jars"
DATA_DIR="../data"
JARS_PREFIX="jars"
DATA_PREFIX="store"

echo "=========================================="
echo "S3 BUCKETS SETUP SCRIPT"
echo "=========================================="
echo ""
echo "Region: $REGION"
echo "Account ID: $ACCOUNT_ID"
echo ""
echo "Buckets to create:"
echo "- Artifacts Bucket: $ARTIFACTS_BUCKET"
echo "- Parquet Store Bucket: $PARQUET_BUCKET"
echo ""
echo "JAR files to upload from: $JARS_DIR"
echo "Data files to upload from: $DATA_DIR"
echo ""

# Step 1: Create Artifacts Bucket
echo "=========================================="
echo "STEP 1: CREATE ARTIFACTS BUCKET"
echo "=========================================="
echo ""
echo "Creating bucket: $ARTIFACTS_BUCKET"

if aws s3api head-bucket --bucket "$ARTIFACTS_BUCKET" --region "$REGION" 2>/dev/null; then
    echo "✅ Bucket $ARTIFACTS_BUCKET already exists"
else
    echo "Creating bucket $ARTIFACTS_BUCKET..."
    if [ "$REGION" = "us-east-1" ]; then
        # us-east-1 doesn't need LocationConstraint
        aws s3api create-bucket --bucket "$ARTIFACTS_BUCKET" --region "$REGION"
    else
        # Other regions need LocationConstraint
        aws s3api create-bucket \
            --bucket "$ARTIFACTS_BUCKET" \
            --region "$REGION" \
            --create-bucket-configuration LocationConstraint="$REGION"
    fi
    
    if [ $? -eq 0 ]; then
        echo "✅ Successfully created bucket: $ARTIFACTS_BUCKET"
    else
        echo "❌ Failed to create bucket: $ARTIFACTS_BUCKET"
        exit 1
    fi
fi

echo ""

# Step 2: Create Parquet Store Bucket
echo "=========================================="
echo "STEP 2: CREATE PARQUET STORE BUCKET"
echo "=========================================="
echo ""
echo "Creating bucket: $PARQUET_BUCKET"

if aws s3api head-bucket --bucket "$PARQUET_BUCKET" --region "$REGION" 2>/dev/null; then
    echo "✅ Bucket $PARQUET_BUCKET already exists"
else
    echo "Creating bucket $PARQUET_BUCKET..."
    if [ "$REGION" = "us-east-1" ]; then
        # us-east-1 doesn't need LocationConstraint
        aws s3api create-bucket --bucket "$PARQUET_BUCKET" --region "$REGION"
    else
        # Other regions need LocationConstraint
        aws s3api create-bucket \
            --bucket "$PARQUET_BUCKET" \
            --region "$REGION" \
            --create-bucket-configuration LocationConstraint="$REGION"
    fi
    
    if [ $? -eq 0 ]; then
        echo "✅ Successfully created bucket: $PARQUET_BUCKET"
    else
        echo "❌ Failed to create bucket: $PARQUET_BUCKET"
        exit 1
    fi
fi

echo ""

# Step 3: Upload JAR Files
echo "=========================================="
echo "STEP 3: UPLOAD JAR FILES"
echo "=========================================="
echo ""

# Check if jars directory exists
if [ ! -d "$JARS_DIR" ]; then
    echo "❌ JAR directory not found: $JARS_DIR"
    echo "Please ensure the jars directory exists with the required JAR files"
    exit 1
fi

# List JAR files
echo "JAR files found in $JARS_DIR:"
ls -la "$JARS_DIR"/*.jar 2>/dev/null || {
    echo "❌ No JAR files found in $JARS_DIR"
    exit 1
}

echo ""
echo "Uploading JAR files to s3://$ARTIFACTS_BUCKET/$JARS_PREFIX/"

# Upload each JAR file
for jar_file in "$JARS_DIR"/*.jar; do
    if [ -f "$jar_file" ]; then
        jar_name=$(basename "$jar_file")
        echo "Uploading: $jar_name"
        
        if aws s3 cp "$jar_file" "s3://$ARTIFACTS_BUCKET/$JARS_PREFIX/$jar_name" --region "$REGION"; then
            echo "  ✅ Successfully uploaded: $jar_name"
        else
            echo "  ❌ Failed to upload: $jar_name"
            exit 1
        fi
    fi
done

echo ""

# Step 4: Upload Data Files
echo "=========================================="
echo "STEP 4: UPLOAD DATA FILES"
echo "=========================================="
echo ""

# Check if data directory exists
if [ ! -d "$DATA_DIR" ]; then
    echo "❌ Data directory not found: $DATA_DIR"
    echo "Please ensure the data directory exists with parquet files"
    exit 1
fi

# List data files
echo "Data files found in $DATA_DIR:"
ls -la "$DATA_DIR"/*.parquet 2>/dev/null || {
    echo "❌ No parquet files found in $DATA_DIR"
    exit 1
}

echo ""
echo "Uploading data files to s3://$PARQUET_BUCKET/$DATA_PREFIX/"

# Upload each parquet file
for data_file in "$DATA_DIR"/*.parquet; do
    if [ -f "$data_file" ]; then
        data_name=$(basename "$data_file")
        echo "Uploading: $data_name"
        
        if aws s3 cp "$data_file" "s3://$PARQUET_BUCKET/$DATA_PREFIX/$data_name" --region "$REGION"; then
            echo "  ✅ Successfully uploaded: $data_name"
        else
            echo "  ❌ Failed to upload: $data_name"
            exit 1
        fi
    fi
done

echo ""

# Step 5: Verify Uploads
echo "=========================================="
echo "STEP 5: VERIFY UPLOADS"
echo "=========================================="
echo ""
echo "Listing uploaded JAR files:"
aws s3 ls "s3://$ARTIFACTS_BUCKET/$JARS_PREFIX/" --region "$REGION"

echo ""
echo "Listing uploaded data files:"
aws s3 ls "s3://$PARQUET_BUCKET/$DATA_PREFIX/" --region "$REGION"

echo ""
echo "Verifying bucket access:"
echo "- Artifacts bucket contents:"
aws s3 ls "s3://$ARTIFACTS_BUCKET/" --region "$REGION"

echo ""
echo "- Parquet store bucket contents:"
aws s3 ls "s3://$PARQUET_BUCKET/" --region "$REGION"

echo ""
echo "=========================================="
echo "S3 BUCKETS SETUP COMPLETED"
echo "=========================================="
echo ""
echo "✅ Created buckets:"
echo "   - $ARTIFACTS_BUCKET (with JAR files)"
echo "   - $PARQUET_BUCKET (with parquet data files)"
echo ""
echo "✅ Uploaded dependencies:"
echo "   - JAR files to: s3://$ARTIFACTS_BUCKET/$JARS_PREFIX/"
echo "   - Data files to: s3://$PARQUET_BUCKET/$DATA_PREFIX/"
echo ""
echo "Next steps:"
echo "1. Update infrastructure scripts to use these bucket names"
echo "2. Run the deployment scripts"
echo ""
echo "Bucket URLs for reference:"
echo "- Artifacts: s3://$ARTIFACTS_BUCKET"
echo "- Parquet Store: s3://$PARQUET_BUCKET"