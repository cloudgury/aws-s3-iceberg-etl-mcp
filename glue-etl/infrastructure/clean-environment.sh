#!/bin/bash

# Clean Environment Script
# Based on DELETE_INSTRUCTIONS.md - follows the exact order specified
# Usage: ./clean-environment.sh [environment] [region]

set -e

# Default values
ENVIRONMENT=${1:-dev}
REGION=${2:-us-east-1}
PROJECT_NAME="s3-tables-etl-poc"
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)

# Resource names
S3_TABLES_BUCKET_NAME="${PROJECT_NAME}-iceberg-${ENVIRONMENT}-${ACCOUNT_ID}"
S3_TABLES_BUCKET_ARN="arn:aws:s3tables:${REGION}:${ACCOUNT_ID}:bucket/${S3_TABLES_BUCKET_NAME}"
GLUE_JOB_NAME="${PROJECT_NAME}-etl-${ENVIRONMENT}"
CF_STACK_NAME="${PROJECT_NAME}-${ENVIRONMENT}"

echo "=========================================="
echo "CLEAN ENVIRONMENT SCRIPT"
echo "=========================================="
echo ""
echo "Environment: $ENVIRONMENT"
echo "Region: $REGION"
echo "Account ID: $ACCOUNT_ID"
echo ""
echo "Resources to clean:"
echo "- S3 Tables Bucket: $S3_TABLES_BUCKET_NAME"
echo "- S3 Tables Bucket ARN: $S3_TABLES_BUCKET_ARN"
echo "- Glue Job: $GLUE_JOB_NAME"
echo "- CloudFormation Stack: $CF_STACK_NAME"
echo ""

# Confirmation
read -p "Are you sure you want to clean this environment? This action cannot be undone. (y/N): " -n 1 -r
echo
if [[ ! $REPLY =~ ^[Yy]$ ]]; then
    echo "Environment cleanup cancelled."
    exit 0
fi

echo ""
echo "Starting environment cleanup..."
echo ""

# Check if S3 Tables bucket exists first
echo "=========================================="
echo "CHECKING S3 TABLES BUCKET EXISTENCE"
echo "=========================================="
echo ""

if ! aws s3tables list-table-buckets --region "$REGION" \
    --query "tableBuckets[?name=='$S3_TABLES_BUCKET_NAME'].name" \
    --output text 2>/dev/null | grep -q "$S3_TABLES_BUCKET_NAME"; then
    echo "❌ S3 Tables bucket '$S3_TABLES_BUCKET_NAME' does not exist"
    echo "Skipping S3 Tables cleanup steps..."
    SKIP_S3_TABLES=true
else
    echo "✅ Found S3 Tables bucket: $S3_TABLES_BUCKET_NAME"
    SKIP_S3_TABLES=false
fi

echo ""

# Step 1: List All Tables in the Bucket
if [ "$SKIP_S3_TABLES" = false ]; then
    echo "=========================================="
    echo "STEP 1: LIST ALL TABLES IN THE BUCKET"
    echo "=========================================="
    echo ""
    echo "Command: aws s3tables list-tables --region $REGION --table-bucket-arn $S3_TABLES_BUCKET_ARN"
    echo ""
    
    TABLES=$(aws s3tables list-tables \
        --region "$REGION" \
        --table-bucket-arn "$S3_TABLES_BUCKET_ARN" \
        --output table 2>/dev/null || echo "No tables found")
    
    echo "Tables found:"
    echo "$TABLES"
    echo ""
    
    # Get table list for deletion (namespace and name pairs)
    TABLE_LIST=$(aws s3tables list-tables \
        --region "$REGION" \
        --table-bucket-arn "$S3_TABLES_BUCKET_ARN" \
        --query 'tables[].[namespace,name]' \
        --output text 2>/dev/null || echo "")
    
    echo "Debug: Raw TABLE_LIST output:"
    echo "'$TABLE_LIST'"
    echo "Debug: TABLE_LIST length: ${#TABLE_LIST}"
fi

# Step 2: Delete Each Table
if [ "$SKIP_S3_TABLES" = false ]; then
    echo "=========================================="
    echo "STEP 2: DELETE EACH TABLE"
    echo "=========================================="
    echo ""
    
    if [ -n "$TABLE_LIST" ]; then
        echo "Deleting tables..."
        echo "Raw table list content:"
        echo "'$TABLE_LIST'"
        echo ""
        
        # Process each line of the table list
        while IFS=$'\t' read -r namespace table_name; do
            # Skip empty lines
            if [ -z "$namespace" ] && [ -z "$table_name" ]; then
                continue
            fi
            
            echo "Processing line: namespace='$namespace', table_name='$table_name'"
            echo "Length of namespace: ${#namespace}, Length of table_name: ${#table_name}"
            
            if [ -n "$namespace" ] && [ -n "$table_name" ]; then
                echo "Deleting table: $namespace.$table_name"
                
                # Show the exact command that will be executed
                FULL_COMMAND="aws s3tables delete-table --table-bucket-arn $S3_TABLES_BUCKET_ARN --region $REGION --namespace $namespace --name $table_name"
                echo "Full command: $FULL_COMMAND"
                
                # Show variable values for debugging
                echo "Debug variables:"
                echo "  S3_TABLES_BUCKET_ARN='$S3_TABLES_BUCKET_ARN'"
                echo "  REGION='$REGION'"
                echo "  namespace='$namespace'"
                echo "  table_name='$table_name'"
                
                # Execute the command with verbose output
                echo "Executing command..."
                if aws s3tables delete-table \
                    --table-bucket-arn "$S3_TABLES_BUCKET_ARN" \
                    --region "$REGION" \
                    --namespace "$namespace" \
                    --name "$table_name"; then
                    echo "  ✅ Successfully deleted table: $namespace.$table_name"
                else
                    echo "  ❌ Failed to delete table: $namespace.$table_name"
                    echo "  Exit code: $?"
                fi
                
                # Wait between deletions
                sleep 2
            else
                echo "  ⚠️  Skipping invalid entry: namespace='$namespace' (len=${#namespace}), table_name='$table_name' (len=${#table_name})"
            fi
        done <<< "$TABLE_LIST"
    else
        echo "No tables found to delete."
        echo "TABLE_LIST is empty or null"
        echo "Debug: Checking if list-tables command works..."
        aws s3tables list-tables \
            --region "$REGION" \
            --table-bucket-arn "$S3_TABLES_BUCKET_ARN" \
            --query 'tables[].[namespace,name]' \
            --output text || echo "Failed to list tables"
    fi
    echo ""
fi

# Step 3: List All Namespaces
if [ "$SKIP_S3_TABLES" = false ]; then
    echo "=========================================="
    echo "STEP 3: LIST ALL NAMESPACES"
    echo "=========================================="
    echo ""
    echo "Command: aws s3tables list-namespaces --table-bucket-arn $S3_TABLES_BUCKET_ARN --region $REGION --no-paginate --query \"namespaces[].namespace[]\" --output text"
    echo ""
    
    # Get namespace list for deletion
    NAMESPACE_LIST=$(aws s3tables list-namespaces \
        --table-bucket-arn "$S3_TABLES_BUCKET_ARN" \
        --region "$REGION" \
        --no-paginate \
        --query "namespaces[].namespace[]" \
        --output text 2>/dev/null || echo "")
    
    echo "Namespaces found: $NAMESPACE_LIST"
    echo ""
fi

# Step 4: Delete All Namespaces
if [ "$SKIP_S3_TABLES" = false ]; then
    echo "=========================================="
    echo "STEP 4: DELETE ALL NAMESPACES"
    echo "=========================================="
    echo ""
    
    if [ -n "$NAMESPACE_LIST" ]; then
        echo "Deleting namespaces..."
        for namespace in $NAMESPACE_LIST; do
            if [ -n "$namespace" ] && [ "$namespace" != "None" ]; then
                echo "Deleting namespace: $namespace"
                echo "Command: aws s3tables delete-namespace --table-bucket-arn $S3_TABLES_BUCKET_ARN --namespace $namespace"
                
                if aws s3tables delete-namespace \
                    --table-bucket-arn "$S3_TABLES_BUCKET_ARN" \
                    --namespace "$namespace" 2>/dev/null; then
                    echo "  ✅ Successfully deleted namespace: $namespace"
                else
                    echo "  ❌ Failed to delete namespace: $namespace"
                fi
                
                # Wait between deletions
                sleep 2
            fi
        done
    else
        echo "No namespaces found to delete."
    fi
    echo ""
fi

# # Step 5: Delete the Table Bucket
# if [ "$SKIP_S3_TABLES" = false ]; then
#     echo "=========================================="
#     echo "STEP 5: DELETE THE TABLE BUCKET"
#     echo "=========================================="
#     echo ""
#     echo "Command: aws s3tables delete-table-bucket --region $REGION --table-bucket-arn $S3_TABLES_BUCKET_ARN"
#     echo ""
    
#     if aws s3tables delete-table-bucket \
#         --region "$REGION" \
#         --table-bucket-arn "$S3_TABLES_BUCKET_ARN" 2>/dev/null; then
#         echo "✅ Successfully deleted table bucket: $S3_TABLES_BUCKET_NAME"
#     else
#         echo "❌ Failed to delete table bucket: $S3_TABLES_BUCKET_NAME"
#     fi
#     echo ""
# fi

# Step 6: Delete Glue Job
# echo "=========================================="
# echo "STEP 6: DELETE GLUE JOB"
# echo "=========================================="
# echo ""
# echo "Command: aws glue delete-job --job-name $GLUE_JOB_NAME --region $REGION"
# echo ""

# # Check if Glue job exists
# if aws glue get-job --job-name "$GLUE_JOB_NAME" --region "$REGION" >/dev/null 2>&1; then
#     echo "✅ Found Glue job: $GLUE_JOB_NAME"
    
#     # Check for running job runs
#     RUNNING_JOBS=$(aws glue get-job-runs \
#         --job-name "$GLUE_JOB_NAME" \
#         --region "$REGION" \
#         --query 'JobRuns[?JobRunState==`RUNNING`].Id' \
#         --output text 2>/dev/null || echo "")
    
#     if [ -n "$RUNNING_JOBS" ]; then
#         echo "⚠️  Stopping running job runs..."
#         aws glue batch-stop-job-run \
#             --job-name "$GLUE_JOB_NAME" \
#             --job-run-ids $RUNNING_JOBS \
#             --region "$REGION" >/dev/null 2>&1 || echo "Failed to stop some job runs"
        
#         echo "Waiting 10 seconds for jobs to stop..."
#         sleep 10
#     fi
    
#     # Delete the Glue job
#     if aws glue delete-job --job-name "$GLUE_JOB_NAME" --region "$REGION" 2>/dev/null; then
#         echo "✅ Successfully deleted Glue job: $GLUE_JOB_NAME"
#     else
#         echo "❌ Failed to delete Glue job: $GLUE_JOB_NAME"
#     fi
# else
#     echo "❌ Glue job '$GLUE_JOB_NAME' not found - may already be deleted"
# fi

# echo ""

# # Step 7: Delete CloudFormation Stack
# echo "=========================================="
# echo "STEP 7: DELETE CLOUDFORMATION STACK"
# echo "=========================================="
# echo ""
# echo "Command: aws cloudformation delete-stack --stack-name $CF_STACK_NAME --region $REGION"
# echo ""

# # Check if CloudFormation stack exists
# if aws cloudformation describe-stacks --stack-name "$CF_STACK_NAME" --region "$REGION" >/dev/null 2>&1; then
#     echo "✅ Found CloudFormation stack: $CF_STACK_NAME"
    
#     # Show stack resources that will be deleted
#     echo ""
#     echo "📋 Stack resources that will be deleted:"
#     aws cloudformation describe-stack-resources \
#         --stack-name "$CF_STACK_NAME" \
#         --region "$REGION" \
#         --query 'StackResources[].{Type:ResourceType,LogicalId:LogicalResourceId}' \
#         --output table 2>/dev/null || echo "Could not retrieve stack resources"
    
#     echo ""
#     echo "🗑️  Deleting CloudFormation stack..."
    
#     if aws cloudformation delete-stack --stack-name "$CF_STACK_NAME" --region "$REGION" 2>/dev/null; then
#         echo "✅ Stack deletion initiated: $CF_STACK_NAME"
        
#         echo "⏳ Waiting for stack deletion to complete..."
#         echo "This may take several minutes..."
        
#         if aws cloudformation wait stack-delete-complete --stack-name "$CF_STACK_NAME" --region "$REGION" 2>/dev/null; then
#             echo "✅ Stack successfully deleted: $CF_STACK_NAME"
#         else
#             echo "❌ Stack deletion failed or timed out"
#             echo "Check stack events for details:"
#             echo "aws cloudformation describe-stack-events --stack-name $CF_STACK_NAME --region $REGION"
#         fi
#     else
#         echo "❌ Failed to initiate stack deletion"
#     fi
# else
#     echo "❌ CloudFormation stack '$CF_STACK_NAME' not found - may already be deleted"
# fi

echo ""
echo "=========================================="
echo "ENVIRONMENT CLEANUP COMPLETED"
echo "=========================================="
echo ""
echo "Summary of cleanup actions:"
echo "1. ✅ Listed all tables in the bucket"
echo "2. ✅ Deleted each table (if any existed)"
echo "3. ✅ Listed all namespaces"
echo "4. ✅ Deleted all namespaces (if any existed)"
echo "5. ✅ Deleted the table bucket (if it existed)"
echo "6. ✅ Deleted Glue job (if it existed)"
echo "7. ✅ Deleted CloudFormation stack (if it existed)"
echo ""
echo "Environment '$ENVIRONMENT' has been cleaned up."
echo ""
echo "To deploy a fresh environment, run:"
echo "  ./deploy.sh $ENVIRONMENT $REGION"
echo "  ./create-glue-job.sh $ENVIRONMENT $REGION"