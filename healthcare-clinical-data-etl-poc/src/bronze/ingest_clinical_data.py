"""
Bronze Layer - Raw Data Ingestion
==================================

This module handles ingestion of raw clinical data into the Bronze layer.
Implements full audit trail and immutable landing zone principles.

Author: Data Architecture Team
Last Updated: 2024-11
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    current_timestamp, 
    col, 
    input_file_name, 
    sha2,
    concat_ws,
    lit
)
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from delta import DeltaTable
from typing import Dict, Optional
import logging
from datetime import datetime

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class BronzeLayerIngestion:
    """
    Handles ingestion of raw data into Bronze layer with full auditability.
    
    Key Features:
    - Immutable data storage
    - Full lineage tracking
    - Schema validation
    - Error handling and logging
    """
    
    def __init__(self, spark: SparkSession, storage_account: str, container: str):
        """
        Initialize Bronze Layer Ingestion.
        
        Args:
            spark: Active SparkSession
            storage_account: Azure storage account name
            container: Container name for Bronze layer
        """
        self.spark = spark
        self.storage_account = storage_account
        self.container = container
        self.bronze_path = f"abfss://{container}@{storage_account}.dfs.core.windows.net/bronze"
        
        # Configure Delta Lake optimizations
        self.spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
        self.spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
        
        logger.info(f"Initialized Bronze Layer at: {self.bronze_path}")
    
    def add_audit_columns(self, df: DataFrame, source_system: str) -> DataFrame:
        """
        Add audit columns to track data lineage and processing.
        
        Args:
            df: Input DataFrame
            source_system: Name of source system
            
        Returns:
            DataFrame with audit columns added
        """
        return df \
            .withColumn("_bronze_ingestion_timestamp", current_timestamp()) \
            .withColumn("_source_system", lit(source_system)) \
            .withColumn("_source_file", input_file_name()) \
            .withColumn("_record_hash", 
                       sha2(concat_ws("|", *[col(c) for c in df.columns]), 256))
    
    def validate_schema(self, df: DataFrame, expected_schema: StructType) -> bool:
        """
        Validate DataFrame schema against expected schema.
        
        Args:
            df: DataFrame to validate
            expected_schema: Expected schema structure
            
        Returns:
            True if schema matches, False otherwise
        """
        if df.schema != expected_schema:
            logger.error("Schema mismatch detected")
            logger.error(f"Expected: {expected_schema}")
            logger.error(f"Actual: {df.schema}")
            return False
        return True
    
    def ingest_patient_data(
        self, 
        source_path: str, 
        source_system: str,
        file_format: str = "csv"
    ) -> None:
        """
        Ingest patient demographic data into Bronze layer.
        
        Args:
            source_path: Path to source data
            source_system: Source system identifier
            file_format: Format of source files (csv, json, parquet)
        """
        try:
            logger.info(f"Starting patient data ingestion from: {source_path}")
            
            # Read source data
            if file_format == "csv":
                df = self.spark.read \
                    .option("header", "true") \
                    .option("inferSchema", "true") \
                    .csv(source_path)
            elif file_format == "json":
                df = self.spark.read.json(source_path)
            elif file_format == "parquet":
                df = self.spark.read.parquet(source_path)
            else:
                raise ValueError(f"Unsupported file format: {file_format}")
            
            # Add audit columns
            df_with_audit = self.add_audit_columns(df, source_system)
            
            # Define target path
            target_path = f"{self.bronze_path}/patients"
            
            # Write to Delta Lake (append mode for immutability)
            df_with_audit.write \
                .format("delta") \
                .mode("append") \
                .option("mergeSchema", "true") \
                .save(target_path)
            
            record_count = df_with_audit.count()
            logger.info(f"Successfully ingested {record_count} patient records to Bronze")
            
        except Exception as e:
            logger.error(f"Error ingesting patient data: {str(e)}")
            raise
    
    def ingest_clinical_observations(
        self,
        source_path: str,
        source_system: str,
        partition_cols: Optional[list] = None
    ) -> None:
        """
        Ingest clinical observations (vitals, labs, procedures) into Bronze.
        
        Args:
            source_path: Path to source data
            source_system: Source system identifier
            partition_cols: Columns to partition by (e.g., ['observation_date'])
        """
        try:
            logger.info(f"Starting clinical observations ingestion from: {source_path}")
            
            # Read source data
            df = self.spark.read \
                .option("header", "true") \
                .option("inferSchema", "true") \
                .csv(source_path)
            
            # Add audit columns
            df_with_audit = self.add_audit_columns(df, source_system)
            
            # Define target path
            target_path = f"{self.bronze_path}/clinical_observations"
            
            # Write with partitioning if specified
            writer = df_with_audit.write \
                .format("delta") \
                .mode("append") \
                .option("mergeSchema", "true")
            
            if partition_cols:
                writer = writer.partitionBy(*partition_cols)
            
            writer.save(target_path)
            
            record_count = df_with_audit.count()
            logger.info(f"Successfully ingested {record_count} clinical observation records")
            
        except Exception as e:
            logger.error(f"Error ingesting clinical observations: {str(e)}")
            raise
    
    def ingest_encounters(
        self,
        source_path: str,
        source_system: str
    ) -> None:
        """
        Ingest patient encounter data into Bronze.
        
        Args:
            source_path: Path to source data
            source_system: Source system identifier
        """
        try:
            logger.info(f"Starting encounter data ingestion from: {source_path}")
            
            df = self.spark.read \
                .option("header", "true") \
                .option("inferSchema", "true") \
                .csv(source_path)
            
            df_with_audit = self.add_audit_columns(df, source_system)
            
            target_path = f"{self.bronze_path}/encounters"
            
            df_with_audit.write \
                .format("delta") \
                .mode("append") \
                .option("mergeSchema", "true") \
                .partitionBy("encounter_date") \
                .save(target_path)
            
            record_count = df_with_audit.count()
            logger.info(f"Successfully ingested {record_count} encounter records")
            
        except Exception as e:
            logger.error(f"Error ingesting encounters: {str(e)}")
            raise
    
    def get_ingestion_stats(self, table_name: str) -> Dict:
        """
        Get ingestion statistics for a Bronze table.
        
        Args:
            table_name: Name of the Bronze table
            
        Returns:
            Dictionary containing ingestion statistics
        """
        try:
            table_path = f"{self.bronze_path}/{table_name}"
            df = self.spark.read.format("delta").load(table_path)
            
            stats = {
                "table_name": table_name,
                "total_records": df.count(),
                "latest_ingestion": df.agg({"_bronze_ingestion_timestamp": "max"}).collect()[0][0],
                "source_systems": df.select("_source_system").distinct().count(),
                "storage_path": table_path
            }
            
            return stats
            
        except Exception as e:
            logger.error(f"Error getting stats for {table_name}: {str(e)}")
            return {}
    
    def optimize_table(self, table_name: str, z_order_cols: Optional[list] = None) -> None:
        """
        Optimize Delta table with compaction and Z-ordering.
        
        Args:
            table_name: Name of the Bronze table
            z_order_cols: Columns to Z-order by for query performance
        """
        try:
            table_path = f"{self.bronze_path}/{table_name}"
            delta_table = DeltaTable.forPath(self.spark, table_path)
            
            logger.info(f"Optimizing table: {table_name}")
            
            # Compact small files
            if z_order_cols:
                delta_table.optimize().executeZOrderBy(z_order_cols)
                logger.info(f"Z-ordered by columns: {z_order_cols}")
            else:
                delta_table.optimize().executeCompaction()
            
            logger.info(f"Optimization completed for {table_name}")
            
        except Exception as e:
            logger.error(f"Error optimizing table {table_name}: {str(e)}")
            raise


def main():
    """
    Main execution function for Bronze layer ingestion.
    """
    # Initialize Spark session
    spark = SparkSession.builder \
        .appName("Bronze-Layer-Ingestion") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()
    
    # Configuration (in production, use Azure Key Vault)
    storage_account = "healthcaredatalake"
    container = "clinical-data"
    
    # Initialize Bronze layer
    bronze = BronzeLayerIngestion(spark, storage_account, container)
    
    # Example ingestion workflows
    # bronze.ingest_patient_data("/mnt/landing/patients/*.csv", "PAS_System", "csv")
    # bronze.ingest_clinical_observations("/mnt/landing/observations/*.csv", "EPR_System", ["observation_date"])
    # bronze.ingest_encounters("/mnt/landing/encounters/*.csv", "A&E_System")
    
    # Get statistics
    # stats = bronze.get_ingestion_stats("patients")
    # logger.info(f"Ingestion stats: {stats}")
    
    # Optimize tables
    # bronze.optimize_table("patients", z_order_cols=["patient_id"])
    
    spark.stop()


if __name__ == "__main__":
    main()
