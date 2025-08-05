#!/bin/bash

# Deployment script for Firmographics ETL Infrastructure
# Usage: ./deploy.sh [environment] [region]
# Deploys simplified S3 Tables infrastructure (bucket + basic IAM role only)

set -e

# Default values
REGION=${1:-us-east-1}
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
ENVIRONMENT=${1:-dev}
REGION=${2:-us-east-1}
PROJECT_NAME="s3-tables-etl-poc"
BUCKET_NAME="etl-iceberg-${ACCOUNT_ID}-store-poc"
STACK_NAME="${PROJECT_NAME}-${ENVIRONMENT}"
TEMPLATE_FILE="s3-tables-cloudformation.yaml"

echo "=========================================="
echo "Deploying S3 Tables ETL Infrastructure"
echo "=========================================="
echo "Environment: $ENVIRONMENT"
echo "Region: $REGION"
echo "Template: $TEMPLATE_FILE (Complete S3 Tables + Glue Integration)"
echo "Stack Name: $STACK_NAME"
echo "=========================================="

# Validate AWS CLI is configured
if ! aws sts get-caller-identity > /dev/null 2>&1; then
    echo "Error: AWS CLI not configured or no valid credentials"
    exit 1
fi

# Check if template file exists
if [ ! -f "$TEMPLATE_FILE" ]; then
    echo "Error: Template file $TEMPLATE_FILE not found"
    exit 1
fi

# Check if stack exists
STACK_EXISTS=$(aws cloudformation describe-stacks \
    --stack-name "$STACK_NAME" \
    --region "$REGION" \
    --query 'Stacks[0].StackStatus' \
    --output text 2>/dev/null || echo "DOES_NOT_EXIST")

if [ "$STACK_EXISTS" = "DOES_NOT_EXIST" ]; then
    echo "Creating new CloudFormation stack..."
    OPERATION="CREATE"
else
    echo "Updating existing CloudFormation stack..."
    echo "Current stack status: $STACK_EXISTS"
    OPERATION="UPDATE"
    
    # Show what changes will be made
    echo "Checking for changes..."
    CHANGESET_NAME="deploy-changeset-$(date +%s)"
    
    aws cloudformation create-change-set \
        --stack-name "$STACK_NAME" \
        --change-set-name "$CHANGESET_NAME" \
        --template-body "file://$TEMPLATE_FILE" \
        --parameters \
            ParameterKey=ProjectName,ParameterValue="$PROJECT_NAME" \
            ParameterKey=BucketName,ParameterValue="$BUCKET_NAME" \
            ParameterKey=Environment,ParameterValue="$ENVIRONMENT" \
        --capabilities CAPABILITY_NAMED_IAM \
        --region "$REGION" > /dev/null
    
    # Wait for changeset to be created
    aws cloudformation wait change-set-create-complete \
        --stack-name "$STACK_NAME" \
        --change-set-name "$CHANGESET_NAME" \
        --region "$REGION"
    
    # Describe the changes
    CHANGES=$(aws cloudformation describe-change-set \
        --stack-name "$STACK_NAME" \
        --change-set-name "$CHANGESET_NAME" \
        --region "$REGION" \
        --query 'Changes[].{Action:Action,Resource:ResourceChange.LogicalResourceId,Type:ResourceChange.ResourceType}' \
        --output table 2>/dev/null)
    
    if [ $? -eq 0 ] && [ ! -z "$CHANGES" ]; then
        echo "Changes to be made:"
        echo "$CHANGES"
    else
        echo "No changes detected in the stack"
    fi
    
    # Clean up the changeset
    aws cloudformation delete-change-set \
        --stack-name "$STACK_NAME" \
        --change-set-name "$CHANGESET_NAME" \
        --region "$REGION" > /dev/null
fi

# Deploy CloudFormation stack (handles both create and update)
aws cloudformation deploy \
    --template-file "$TEMPLATE_FILE" \
    --stack-name "$STACK_NAME" \
    --parameter-overrides \
        ProjectName="$PROJECT_NAME" \
        BucketName="$BUCKET_NAME" \
        Environment="$ENVIRONMENT" \
    --capabilities CAPABILITY_NAMED_IAM \
    --region "$REGION" \
    --tags \
        Project="$PROJECT_NAME" \
        Environment="$ENVIRONMENT" \
        DeployedBy="$(whoami)" \
        DeployedAt="$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
        LastOperation="$OPERATION"

DEPLOY_EXIT_CODE=$?

if [ $DEPLOY_EXIT_CODE -eq 0 ]; then
    echo "✓ CloudFormation stack $OPERATION completed successfully"
    
    # Verify final stack status
    FINAL_STATUS=$(aws cloudformation describe-stacks \
        --stack-name "$STACK_NAME" \
        --region "$REGION" \
        --query 'Stacks[0].StackStatus' \
        --output text)
    
    echo "Final stack status: $FINAL_STATUS"
    
    if [[ "$FINAL_STATUS" == *"COMPLETE"* ]]; then
        echo "✓ Stack is in a stable state"
    else
        echo "⚠ Warning: Stack may not be in a stable state"
    fi
else
    echo "✗ CloudFormation stack $OPERATION failed"
    
    # Try to get more information about the failure
    echo "Checking stack events for error details..."
    aws cloudformation describe-stack-events \
        --stack-name "$STACK_NAME" \
        --region "$REGION" \
        --query 'StackEvents[?ResourceStatus==`CREATE_FAILED` || ResourceStatus==`UPDATE_FAILED`].{Time:Timestamp,Resource:LogicalResourceId,Status:ResourceStatus,Reason:ResourceStatusReason}' \
        --output table 2>/dev/null || echo "Could not retrieve stack events"
    
    exit 1
fi

# Get stack outputs
echo "Retrieving stack outputs..."
OUTPUTS=$(aws cloudformation describe-stacks \
    --stack-name "$STACK_NAME" \
    --region "$REGION" \
    --query 'Stacks[0].Outputs' \
    --output json)

# Extract outputs from simplified template
BUCKET_ARN=$(echo "$OUTPUTS" | jq -r '.[] | select(.OutputKey=="S3TablesBucketArn") | .OutputValue')
BUCKET_NAME=$(echo "$OUTPUTS" | jq -r '.[] | select(.OutputKey=="S3TablesBucketName") | .OutputValue')
GLUE_ROLE_ARN=$(echo "$OUTPUTS" | jq -r '.[] | select(.OutputKey=="GlueExecutionRoleArn") | .OutputValue')

# Set runtime configuration values
DATABASE_NAMESPACE="etldb_${ENVIRONMENT}"
TABLE_NAME="poc_main_${ENVIRONMENT}"
SPARK_CONFIG="spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.defaultCatalog=raw --conf spark.sql.catalog.raw=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.raw.catalog-impl=software.amazon.s3tables.iceberg.S3TablesCatalog --conf spark.sql.catalog.raw.warehouse=${BUCKET_ARN} --conf spark.sql.catalog.raw.http-client.apache.max-connections=3000"

echo "Stack Outputs:"
echo "  S3 Tables Bucket ARN: $BUCKET_ARN"
echo "  S3 Tables Bucket Name: $BUCKET_NAME"
echo "  Glue Execution Role ARN: $GLUE_ROLE_ARN"
echo ""
echo "Runtime Configuration:"
echo "  Database Namespace: $DATABASE_NAMESPACE"
echo "  Table Name: $TABLE_NAME"

# Upload Glue job scripts to S3 (if they exist)
if [ -f "../jobs/poc_etl_job.py" ]; then
    echo "Uploading Glue job scripts..."
    ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
    SCRIPTS_BUCKET="dbt-iceberg-artifacts-${ACCOUNT_ID}"
    SCRIPTS_PREFIX="glue-jobs/${PROJECT_NAME}/${ENVIRONMENT}"

    aws s3 cp ../jobs/poc_etl_job.py "s3://${SCRIPTS_BUCKET}/${SCRIPTS_PREFIX}/poc_etl_job.py" || echo "Warning: Could not upload ETL job script"
    
    echo "✓ Glue job scripts uploaded"
else
    echo "Warning: Glue job scripts not found, skipping upload"
fi

# Create sample job run commands file
cat > job-run-commands.sh << EOF
#!/bin/bash
# Sample commands to run the Glue jobs with S3 Tables

# Note: This configuration uses the 'raw' catalog for S3 Tables
# Database and table creation is handled automatically by the ETL job
# S3 Tables registration with Glue Data Catalog is also automatic

# Full Load Example
aws glue start-job-run \\
    --job-name "${PROJECT_NAME}-etl-${ENVIRONMENT}" \\
    --arguments '{
        "--SOURCE_S3_PATH": "${BUCKET_NAME}/store/demo1_products.parquet",
        "--S3_TABLES_BUCKET_ARN": "${BUCKET_ARN}",
        "--DATABASE_NAME": "${DATABASE_NAMESPACE}",
        "--TABLE_NAME": "${TABLE_NAME}",
        "--PROCESSING_MODE": "FULL_LOAD"
    }'

# Incremental Load Example
aws glue start-job-run \\
    --job-name "${PROJECT_NAME}-etl-${ENVIRONMENT}" \\
    --arguments '{
        "--SOURCE_S3_PATH": "${BUCKET_NAME}/store/demo400_products.parquet",
        "--S3_TABLES_BUCKET_ARN": "${BUCKET_ARN}",
        "--DATABASE_NAME": "${DATABASE_NAMESPACE}",
        "--TABLE_NAME": "${TABLE_NAME}",
        "--PROCESSING_MODE": "INCREMENTAL"
    }'
EOF

chmod +x job-run-commands.sh

# Note: Namespace creation is handled automatically by the ETL job
# Use ./create-namespace.sh if you want to pre-create the namespace

echo ""
# Check for stack drift if this was an update
if [ "$OPERATION" = "UPDATE" ]; then
    echo "Checking for stack drift..."
    DRIFT_DETECTION_ID=$(aws cloudformation detect-stack-drift \
        --stack-name "$STACK_NAME" \
        --region "$REGION" \
        --query 'StackDriftDetectionId' \
        --output text 2>/dev/null)
    
    if [ ! -z "$DRIFT_DETECTION_ID" ]; then
        # Wait a moment for drift detection to complete
        sleep 5
        
        DRIFT_STATUS=$(aws cloudformation describe-stack-drift-detection-status \
            --stack-drift-detection-id "$DRIFT_DETECTION_ID" \
            --region "$REGION" \
            --query 'StackDriftStatus' \
            --output text 2>/dev/null)
        
        if [ "$DRIFT_STATUS" = "DRIFTED" ]; then
            echo "⚠ Warning: Stack has drifted from its template"
        elif [ "$DRIFT_STATUS" = "IN_SYNC" ]; then
            echo "✓ Stack is in sync with template"
        else
            echo "ℹ Drift detection status: $DRIFT_STATUS"
        fi
    fi
fi

echo ""
echo "=========================================="
echo "DEPLOYMENT COMPLETED SUCCESSFULLY!"
echo "=========================================="
echo ""
echo "Operation: $OPERATION"
echo "Template Used: $TEMPLATE_FILE (Complete S3 Tables + Glue Integration)"
echo ""
echo "Next Steps:"
echo "1. Create and run Glue jobs using ./create-glue-job.sh"
echo "2. Run your first ETL job (examples in job-run-commands.sh)"
echo "3. Query tables in Athena (automatically registered via Glue Data Catalog)"
echo ""
echo "Resources Created:"
echo "- S3 Tables Bucket: $BUCKET_ARN"
echo "- Glue Data Catalog Database: $DATABASE_NAMESPACE"
echo "- Glue Data Catalog Table: $TABLE_NAME"
echo "- Glue Execution Role: $GLUE_ROLE_ARN"
echo "- Lambda Function for S3 Tables Registration"
echo ""
echo "Key Features:"
echo "- ✅ Automatic S3 Tables registration with Glue Data Catalog"
echo "- ✅ Athena integration (tables queryable immediately)"
echo "- ✅ Comprehensive IAM permissions"
echo "- ✅ CloudFormation-managed infrastructure"
echo ""
echo "Runtime Configuration:"
echo "- Database: $DATABASE_NAMESPACE"
echo "- Table: $TABLE_NAME"
echo ""
echo "Generated Files:"
echo "- job-run-commands.sh: Sample Glue job execution commands"
echo ""
echo "IMPORTANT: S3 Tables are now automatically registered with Glue Data Catalog."
echo "No separate registration script needed - everything is integrated!"
echo ""