"""
AWS Glue ETL Job for Product Data Processing
Loads data from S3 parquet files to S3 Tables (Iceberg format) with partitioning
"""

import sys
from datetime import datetime
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.types import *

# Parse job parameters
# Some parameters come from job default arguments, others from runtime arguments
try:
    args = getResolvedOptions(sys.argv, [
        'JOB_NAME',
        'SOURCE_S3_PATH',
        'S3_TABLES_BUCKET_ARN',
        'DATABASE_NAME',
        'TABLE_NAME',
        'PROCESSING_MODE'  # 'FULL_LOAD' or 'INCREMENTAL'
    ])
except Exception as e:
    print(f"Error parsing arguments: {e}")
    print("Available arguments:", sys.argv)
    raise

# Initialize Spark and Glue contexts
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Configure non-static Spark settings for S3 Tables and Iceberg
# Note: spark.sql.extensions must be set at job level via --conf parameter

# Configure S3 Tables catalog
spark.conf.set("spark.sql.defaultCatalog", "raw")
spark.conf.set("spark.sql.catalog.raw", "org.apache.iceberg.spark.SparkCatalog")
spark.conf.set("spark.sql.catalog.raw.catalog-impl", "software.amazon.s3tables.iceberg.S3TablesCatalog")
spark.conf.set("spark.sql.catalog.raw.warehouse", args['S3_TABLES_BUCKET_ARN'])
spark.conf.set("spark.sql.catalog.raw.http-client.apache.max-connections", "3000")

# Configure Glue catalog for Athena compatibility
spark.conf.set("spark.sql.catalog.glue", "org.apache.iceberg.spark.SparkCatalog")
spark.conf.set("spark.sql.catalog.glue.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
spark.conf.set("spark.sql.catalog.glue.warehouse", args['S3_TABLES_BUCKET_ARN'])
spark.conf.set("spark.sql.catalog.glue.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")

# Job parameters
SOURCE_S3_PATH = args['SOURCE_S3_PATH']
DATABASE_NAME = args['DATABASE_NAME']
TABLE_NAME = args['TABLE_NAME']
PROCESSING_MODE = args['PROCESSING_MODE']
FULL_TABLE_NAME = f"{DATABASE_NAME}.{TABLE_NAME}"

print(f"Starting ETL job: {args['JOB_NAME']}")
print(f"Source S3 Path: {SOURCE_S3_PATH}")
print(f"Target Table: {FULL_TABLE_NAME}")
print(f"Processing Mode: {PROCESSING_MODE}")

def create_database_and_table():
    """Create database and table if they don't exist"""
    try:
        # Create namespace in S3 Tables catalog (required even for single table)
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS raw.{DATABASE_NAME}")
        print(f"✓ Created/verified S3 Tables namespace: {DATABASE_NAME}")
        
    except Exception as e:
        print(f"Error creating database/table: {e}")
        raise

def load_and_clean_data():
    """Load data from S3 and apply cleaning transformations"""
    try:
        print(f"Loading data from: {SOURCE_S3_PATH}")
        
        # Read parquet file from S3
        df = spark.read.parquet(SOURCE_S3_PATH) \
            .withColumn("created_at", current_timestamp()) \
            .withColumn("updated_at", current_timestamp())
        record_count = df.count()
        
        print(f"✓ Loaded {record_count:,} records from source")
        return df
        
    except Exception as e:
        print(f"Error loading/cleaning data: {e}")
        raise

def full_load(df):
    """Perform full load - overwrite all partitions"""
    try:
        print("Performing full load (overwrite partitions)...")
        
        # # Use Iceberg's overwritePartitions for efficient full load
        # df.writeTo(f"raw.{FULL_TABLE_NAME}").overwritePartitions()

        # Write to S3 Tables using standard format
        df.write \
            .format("iceberg") \
            .mode("overwrite") \
            .saveAsTable(f'raw.{DATABASE_NAME}.{TABLE_NAME}')
        
        print(f"✓ Full load completed: {df.count():,} records written to raw.{DATABASE_NAME}.{TABLE_NAME}")
        print("✓ Data written to S3 Tables catalog successfully")
        
    except Exception as e:
        print(f"Error during full load: {e}")
        raise

def incremental_load(df):
    """Perform incremental load using MERGE operations"""
    try:
        print("Performing incremental load (MERGE operations)...")
        source_count = df.count()
        print(f"Source data contains {source_count:,} records")
        
        # Get current table count before merge
        current_count = spark.sql(f"SELECT COUNT(*) as count FROM raw.{DATABASE_NAME}.{TABLE_NAME}").collect()[0]['count']
        print(f"Current table contains {current_count:,} records")
        
        # Create temporary view for merge operation
        df.createOrReplaceTempView("source_data")
        print("✓ Created temporary view for merge operation")
        
        # Execute MERGE operation
        merge_sql = f"""
        MERGE INTO raw.{DATABASE_NAME}.{TABLE_NAME} AS target
        USING source_data AS source
        ON target.product_id = source.product_id
        WHEN MATCHED THEN
          UPDATE SET
            product_name = source.product_name,
            product_description = source.product_description,
            product_category = source.product_category,
            product_price = source.product_price,
            sale_date = source.sale_date,
            sales_amount = source.sales_amount,
            updated_at = source.updated_at
        WHEN NOT MATCHED THEN
          INSERT (product_id, product_name, product_description, 
                  product_category, product_price, sale_date, 
                  sales_amount, created_at, updated_at)
          VALUES (source.product_id, source.product_name, source.product_description,
                  source.product_category, source.product_price, source.sale_date,
                  source.sales_amount, source.created_at, source.updated_at)
        """
        
        print("Executing MERGE operation...")
        spark.sql(merge_sql)
        
        # Get statistics
        final_count = spark.sql(f"SELECT COUNT(*) as count FROM raw.{DATABASE_NAME}.{TABLE_NAME}").collect()[0]['count']
        records_added = final_count - current_count
        
        print(f"✓ Incremental load completed successfully")
        print(f"  - Source records processed: {source_count:,}")
        print(f"  - Records before merge: {current_count:,}")
        print(f"  - Records after merge: {final_count:,}")
        print(f"  - Net records added/updated: {records_added:,}")
        
    except Exception as e:
        print(f"Error during incremental load: {e}")
        raise

def optimize_table():
    """Optimize table performance"""
    try:
        print("Optimizing table...")
        
        # Compact small files (Iceberg maintenance)
        spark.sql(f"CALL raw.system.rewrite_data_files(table => 'raw.{DATABASE_NAME}.{TABLE_NAME}')")
        print("✓ Compacted data files")
        
        # Clean up old snapshots (keep last 5)
        spark.sql(f"CALL raw.system.expire_snapshots(table => 'raw.{DATABASE_NAME}.{TABLE_NAME}', retain_last => 5)")
        print("✓ Cleaned up old snapshots")
        
    except Exception as e:
        print(f"Warning: Table optimization failed: {e}")
        # Don't fail the job for optimization issues

def main():
    """Main ETL process"""
    try:
        start_time = datetime.now()
        print(f"ETL job started at: {start_time}")
        
        # Step 1: Create database and table
        create_database_and_table()
        
        # Step 2: Load and clean data
        clean_df = load_and_clean_data()
        
        # Step 3: Load data based on processing mode
        if PROCESSING_MODE == 'FULL_LOAD':
            full_load(clean_df)
        elif PROCESSING_MODE == 'INCREMENTAL':
            incremental_load(clean_df)
        else:
            raise ValueError(f"Invalid processing mode: {PROCESSING_MODE}. Use 'FULL_LOAD' or 'INCREMENTAL'")
        
        # Step 4: Table is already created in Glue catalog during setup
        
        # Step 5: Optimize table (optional, don't fail job if it fails)
        # optimize_table()
        
        # Step 6: Final validation and statistics
        final_stats = spark.sql(f"""
            SELECT 
                COUNT(*) as total_records,
                COUNT(DISTINCT product_id) as unique_products,
                MIN(created_at) as earliest_created,
                MAX(updated_at) as latest_updated
            FROM raw.{DATABASE_NAME}.{TABLE_NAME}
        """).collect()[0]
        
        end_time = datetime.now()
        duration = end_time - start_time
        
        print("\n" + "="*50)
        print("ETL JOB COMPLETED SUCCESSFULLY")
        print("="*50)
        print(f"Processing Mode: {PROCESSING_MODE}")
        print(f"Total Records: {final_stats['total_records']:,}")
        print(f"Unique Products: {final_stats['unique_products']:,}")
        print(f"Earliest Created: {final_stats['earliest_created']}")
        print(f"Latest Updated: {final_stats['latest_updated']}")
        print(f"Duration: {duration}")
        print("="*50)
        
    except Exception as e:
        print(f"\nETL JOB FAILED: {e}")
        raise
    finally:
        # Cleanup
        job.commit()

if __name__ == "__main__":
    main()