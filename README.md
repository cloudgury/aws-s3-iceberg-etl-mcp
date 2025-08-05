# AWS S3 Iceberg ETL Project

This project demonstrates an end-to-end ETL pipeline using AWS Glue, S3 Tables, and Apache Iceberg for processing product data from Parquet files to queryable tables in Athena.

## Project Overview

The ETL pipeline loads product data from S3 Parquet files into S3 Tables using Iceberg format, with automatic registration in AWS Glue Data Catalog for seamless Athena querying. The solution supports both full load and incremental processing modes.

### Architecture Diagram

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   Source Data   │    │   ETL Process    │    │   Target Data   │
│                 │    │                  │    │                 │
│ ┌─────────────┐ │    │ ┌──────────────┐ │    │ ┌─────────────┐ │
│ │ Parquet     │ │────┤ │ AWS Glue ETL │ ├────┤ │ S3 Tables   │ │
│ │ Files       │ │    │ │ Job          │ │    │ │ (Iceberg)   │ │
│ │ (S3 Bucket) │ │    │ │              │ │    │ │             │ │
│ └─────────────┘ │    │ └──────────────┘ │    │ └─────────────┘ │
└─────────────────┘    └──────────────────┘    └─────────────────┘
         │                       │                       │
         │              ┌────────────────┐               │
         │              │ Dependencies   │               │
         │              │ ┌────────────┐ │               │
         └──────────────┤ │ JAR Files  │ │               │
                        │ │ (Iceberg + │ │               │
                        │ │ S3 Tables) │ │               │
                        │ └────────────┘ │               │
                        └────────────────┘               │
                                                         │
┌────────────────────────────────────────────────────────┴─────────-┐
│                    AWS Infrastructure                             │
│                                                                   │
│  ┌───────────────┐  ┌─────────────────┐  ┌──────────────────────┐ │
│  │ Glue Data     │  │ CloudFormation  │  │ IAM Roles &          │ │
│  │ Catalog       │  │ Stack           │  │ Policies             │ │
│  │               │  │                 │  │                      │ │
│  │ - Database    │  │ - S3 Tables     │  │ - Glue Execution     │ │
│  │ - Table       │  │ - Glue Database │  │ - S3 Access          │ │
│  │   Metadata    │  │ - IAM Resources │  │ - S3 Tables Access   │ │
│  └───────────────┘  └─────────────────┘  └──────────────────────┘ │
│                                ↓                                  │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │                    AWS Athena                               │  │
│  │              (Query Interface)                              │  │
│  │                                                             │  │
│  │  SELECT * FROM etldb_dev.poc_main_dev                       │  │
│  │  WHERE product_category = 'Electronics'                     │  │
│  └─────────────────────────────────────────────────────────────┘  │
└───────────────────────────────────────────────────────────────────┘
```

### Key Components

- **S3 Tables**: AWS native table format with Iceberg support
- **AWS Glue**: Serverless ETL service for data processing
- **Apache Iceberg**: Table format for large analytic datasets
- **AWS Athena**: Query service for data analysis
- **CloudFormation**: Infrastructure as Code deployment

## Infrastructure Setup

Run the following scripts in order from the `infrastructure/` folder:

### 01. Setup S3 Buckets
```bash
./01-setup-s3-buckets.sh [region]
```
**Purpose**: Creates required S3 buckets and uploads JAR dependencies and sample data files.
- Creates artifacts bucket for Glue job dependencies
- Creates parquet store bucket for source data
- Uploads Iceberg and S3 Tables JAR files
- Uploads sample Parquet data files

### 02. Deploy Infrastructure
```bash
./02-deploy.sh [environment] [region]
```
**Purpose**: Deploys AWS infrastructure using CloudFormation.
- Creates S3 Tables bucket for Iceberg data storage
- Sets up Glue Data Catalog database
- Creates IAM roles with proper permissions
- Configures automatic table registration

### 03. Create Glue Job
```bash
./03-create-glue-job.sh [environment] [region]
```
**Purpose**: Creates or updates the AWS Glue ETL job.
- Configures Glue job with Iceberg and S3 Tables dependencies
- Sets up Spark configuration for S3 Tables catalog
- Uploads ETL Python script to S3
- Configures job parameters and worker settings

### 04. Run ETL Jobs
```bash
./04-job-run-commands.sh
```
**Purpose**: Contains sample commands to execute ETL jobs.
- Full load example (overwrites existing data)
- Incremental load example (merges new/updated records)
- Configurable processing modes

## Features

- **Dual Processing Modes**: Full load and incremental processing
- **Automatic Schema Evolution**: Iceberg handles schema changes
- **ACID Transactions**: Ensures data consistency
- **Time Travel**: Query historical data snapshots
- **Partition Management**: Efficient data organization
- **Athena Integration**: Direct querying without additional setup

## Data Flow

1. Source data (Parquet files) → S3 bucket
2. Glue ETL job processes data with Iceberg format
3. Data stored in S3 Tables bucket
4. Automatic registration in Glue Data Catalog
5. Tables immediately queryable in Athena

## Usage Examples

**Full Load:**
```bash
aws glue start-job-run \
    --job-name "s3-tables-etl-poc-etl-dev" \
    --arguments '{"--SOURCE_S3_PATH": "s3://bucket/data.parquet", "--PROCESSING_MODE": "FULL_LOAD"}'
```

**Incremental Load:**
```bash
aws glue start-job-run \
    --job-name "s3-tables-etl-poc-etl-dev" \
    --arguments '{"--SOURCE_S3_PATH": "s3://bucket/data.parquet", "--PROCESSING_MODE": "INCREMENTAL"}'
```

## Querying S3 Tables with MCP Server

This project includes MCP (Model Context Protocol) server configuration for querying S3 Tables directly. The MCP server provides a programmatic interface to interact with your S3 Tables data.

### MCP Server Configuration

The MCP server is configured in `.kiro/settings/mcp.json`:

```json
{
  "mcpServers": {
    "awslabs.s3-tables-mcp-server": {
      "command": "uvx",
      "args": ["awslabs.s3-tables-mcp-server@latest"],
      "env": {
        "AWS_PROFILE": "aws-profile",
        "AWS_REGION": "us-east-1"
      },
      "disabled": false,
      "autoApprove": ["list_table_buckets", "list_tables", "query_database"]
    }
  }
}
```

### Prerequisites for MCP Server

1. **Install uvx** (if not already installed):
   ```bash
   pip install uvx
   ```

2. **Configure AWS Profile**: Ensure your AWS profile is set up correctly:
   ```bash
   aws configure --profile aws-profile
   ```

3. **Update MCP Configuration**: Modify the AWS_PROFILE and AWS_REGION in `.kiro/settings/mcp.json` to match your setup.

### Using the MCP Server

Once configured, you can use the MCP server to:

#### List Table Buckets
```bash
# Lists all S3 table buckets in your account
mcp list_table_buckets
```

#### List Tables in a Bucket
```bash
# Lists all tables in the specified S3 Tables bucket
mcp list_tables --bucket-name "s3-tables-etl-poc-iceberg-dev-{account-id}"
```

#### Query Database Tables
```bash
# Execute SQL queries against your S3 Tables
mcp query_database --query "SELECT * FROM etldb_dev.poc_main_dev LIMIT 10"
```

### Example MCP Queries

**Count Records:**
```sql
SELECT COUNT(*) as total_records 
FROM etldb_dev.poc_main_dev
```

**Product Analysis:**
```sql
SELECT 
    product_category,
    COUNT(*) as product_count,
    AVG(product_price) as avg_price
FROM etldb_dev.poc_main_dev 
GROUP BY product_category
ORDER BY product_count DESC
```

**Recent Data:**
```sql
SELECT product_name, product_price, updated_at
FROM etldb_dev.poc_main_dev 
WHERE updated_at >= CURRENT_DATE - INTERVAL '7' DAY
ORDER BY updated_at DESC
```

### MCP Server Benefits

- **Direct S3 Tables Access**: Query data without going through Athena
- **Programmatic Interface**: Integrate with applications and scripts
- **Real-time Queries**: Access data as soon as it's written to S3 Tables
- **Cost Effective**: No additional query charges compared to Athena

## Prerequisites

- AWS CLI configured with appropriate permissions
- Boto3 and AWS SDK access
- S3, Glue, CloudFormation, and S3 Tables permissions

## Cleanup

To remove all resources:
```bash
./clean-environment.sh
```