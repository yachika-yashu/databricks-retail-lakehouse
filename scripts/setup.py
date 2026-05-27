"""
Databricks Setup Utilities
This module provides helper functions for setting up the Databricks lakehouse environment.
"""

from datetime import datetime
from pyspark.sql.functions import col, current_timestamp


class DatabricksSetup:
    """Utilities for Databricks Lakehouse Setup"""
    
    @staticmethod
    def create_database(spark, db_name, comment=""):
        """Create a new database if it doesn't exist"""
        spark.sql(f"""
            CREATE DATABASE IF NOT EXISTS {db_name}
            COMMENT '{comment}'
        """)
        print(f"✓ Database '{db_name}' created successfully")
    
    @staticmethod
    def show_databases(spark):
        """Display all databases"""
        spark.sql("SHOW DATABASES").show()
    
    @staticmethod
    def set_database(spark, db_name):
        """Set the current database"""
        spark.sql(f"USE {db_name}")
        print(f"✓ Current database set to: {db_name}")
    
    @staticmethod
    def get_current_database(spark):
        """Get the current database name"""
        result = spark.sql("SELECT current_database()").collect()[0][0]
        print(f"Current database: {result}")
        return result
    
    @staticmethod
    def add_ingestion_timestamp(df):
        """Add ingestion timestamp column to dataframe"""
        return df.withColumn("ingestion_timestamp", current_timestamp())
    
    @staticmethod
    def get_last_processed_timestamp(spark, table_name, timestamp_column="last_updated"):
        """Get the maximum timestamp from a table (for incremental processing)"""
        try:
            result = spark.sql(f"""
                SELECT MAX({timestamp_column}) FROM {table_name}
            """).collect()[0][0]
            return result if result else "1900-01-01 00:00:00"
        except Exception as e:
            print(f"Note: Table might not exist yet. Error: {e}")
            return "1900-01-01 00:00:00"
    
    @staticmethod
    def archive_file(dbutils, source_path, archive_folder):
        """Archive a processed file"""
        try:
            timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
            archive_path = f"{archive_folder}/{timestamp}"
            dbutils.fs.mv(source_path, archive_path)
            print(f"✓ File archived: {source_path} → {archive_path}")
            return archive_path
        except Exception as e:
            print(f"✗ Error archiving file: {e}")
            return None
    
    @staticmethod
    def get_table_stats(spark, table_name):
        """Get statistics about a table"""
        stats = spark.sql(f"""
            SELECT 
                COUNT(*) as total_records,
                COUNT(DISTINCT *) as distinct_records
            FROM {table_name}
        """).collect()[0]
        
        print(f"\nTable: {table_name}")
        print(f"Total Records: {stats[0]:,}")
        print(f"Distinct Records: {stats[1]:,}")


class DataQualityChecks:
    """Data quality validation functions"""
    
    @staticmethod
    def validate_email(df, email_column="email"):
        """Check for null emails"""
        null_count = df.filter(col(email_column).isNull()).count()
        total = df.count()
        percentage = (null_count / total * 100) if total > 0 else 0
        print(f"Null emails: {null_count}/{total} ({percentage:.2f}%)")
        return null_count
    
    @staticmethod
    def validate_age_range(df, age_column="age", min_age=18, max_age=100):
        """Check for valid age range"""
        invalid = df.filter((col(age_column) < min_age) | (col(age_column) > max_age)).count()
        total = df.count()
        percentage = (invalid / total * 100) if total > 0 else 0
        print(f"Invalid ages: {invalid}/{total} ({percentage:.2f}%)")
        return invalid
    
    @staticmethod
    def validate_positive_amount(df, amount_column="total_amount"):
        """Check for negative amounts"""
        negative = df.filter(col(amount_column) < 0).count()
        total = df.count()
        percentage = (negative / total * 100) if total > 0 else 0
        print(f"Negative amounts: {negative}/{total} ({percentage:.2f}%)")
        return negative
    
    @staticmethod
    def generate_quality_report(spark, table_name):
        """Generate a comprehensive quality report"""
        print(f"\n{'='*50}")
        print(f"Data Quality Report: {table_name}")
        print(f"{'='*50}")
        
        df = spark.read.table(table_name)
        row_count = df.count()
        col_count = len(df.columns)
        
        print(f"\nBasic Stats:")
        print(f"  Total Rows: {row_count:,}")
        print(f"  Total Columns: {col_count}")
        
        print(f"\nNull Counts:")
        null_counts = df.select([
            (1 - (df.count() - df.filter(col(c).isNull()).count()) / df.count()) * 100 
            for c in df.columns
        ]).collect()
        
        for col_name in df.columns:
            null_count = df.filter(col(col_name).isNull()).count()
            null_pct = (null_count / row_count * 100) if row_count > 0 else 0
            print(f"  {col_name}: {null_count} ({null_pct:.2f}%)")


class DeltaOptimization:
    """Delta Lake optimization utilities"""
    
    @staticmethod
    def optimize_table(spark, table_name):
        """Optimize a Delta table"""
        spark.sql(f"OPTIMIZE {table_name}")
        print(f"✓ Table {table_name} optimized")
    
    @staticmethod
    def vacuum_table(spark, table_name, days=7):
        """Clean up old versions of a Delta table"""
        spark.sql(f"VACUUM {table_name} RETAIN {days} DAYS")
        print(f"✓ Table {table_name} vacuumed (retained {days} days)")
    
    @staticmethod
    def describe_table(spark, table_name):
        """Get detailed table information"""
        spark.sql(f"DESCRIBE DETAIL {table_name}").show(truncate=False)
    
    @staticmethod
    def get_table_version_history(spark, table_name, limit=10):
        """Get version history of a table"""
        spark.sql(f"DESCRIBE HISTORY {table_name} LIMIT {limit}").show(truncate=False)


# Example usage
if __name__ == "__main__":
    """
    Example usage of these utilities in Databricks notebook:
    
    from scripts.setup import DatabricksSetup, DataQualityChecks
    
    # Create databases
    DatabricksSetup.create_database(spark, "globalretail_bronze")
    DatabricksSetup.create_database(spark, "globalretail_silver")
    DatabricksSetup.create_database(spark, "globalretail_gold")
    
    # Set current database
    DatabricksSetup.set_database(spark, "globalretail_bronze")
    
    # Get quality report
    DataQualityChecks.generate_quality_report(spark, "bronze_customer")
    """
    pass
