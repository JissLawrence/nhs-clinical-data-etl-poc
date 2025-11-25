"""
Unit Tests for Bronze Layer Ingestion
=====================================

Demonstrates testing approach for ETL pipeline.

Author: Data Architecture Team
Last Updated: 2024-11
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
from datetime import datetime
import sys
import os

# Add parent directory to path for imports
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../..')))


@pytest.fixture(scope="session")
def spark():
    """Create a Spark session for testing."""
    spark = SparkSession.builder \
        .appName("UnitTests") \
        .master("local[2]") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()
    
    yield spark
    
    spark.stop()


@pytest.fixture
def sample_patient_data(spark):
    """Create sample patient data for testing."""
    schema = StructType([
        StructField("healthcare_number", StringType(), False),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("date_of_birth", StringType(), True),
        StructField("gender", StringType(), True),
        StructField("postcode", StringType(), True)
    ])
    
    data = [
        ("1234567890", "John", "Smith", "1980-01-15", "M", "SW1A 1AA"),
        ("2345678901", "Jane", "Doe", "1975-05-20", "F", "E1 6AN"),
        ("3456789012", "Bob", "Johnson", "1990-11-30", "M", "M1 1AE"),
        ("1234567890", "John", "Smith", "1980-01-15", "M", "SW1A 1AA"),  # Duplicate
    ]
    
    return spark.createDataFrame(data, schema)


class TestBronzeLayerIngestion:
    """Test cases for Bronze layer ingestion."""
    
    def test_add_audit_columns(self, spark, sample_patient_data):
        """Test that audit columns are correctly added."""
        from bronze.ingest_clinical_data import BronzeLayerIngestion
        
        bronze = BronzeLayerIngestion(spark, "test-storage", "test-container")
        
        result_df = bronze.add_audit_columns(sample_patient_data, "TEST_SYSTEM")
        
        # Check audit columns exist
        assert "_bronze_ingestion_timestamp" in result_df.columns
        assert "_source_system" in result_df.columns
        assert "_record_hash" in result_df.columns
        
        # Check values
        result = result_df.collect()
        assert all(row["_source_system"] == "TEST_SYSTEM" for row in result)
        assert all(row["_record_hash"] is not None for row in result)
    
    def test_schema_validation_success(self, spark, sample_patient_data):
        """Test schema validation with matching schema."""
        from bronze.ingest_clinical_data import BronzeLayerIngestion
        
        bronze = BronzeLayerIngestion(spark, "test-storage", "test-container")
        
        expected_schema = sample_patient_data.schema
        is_valid = bronze.validate_schema(sample_patient_data, expected_schema)
        
        assert is_valid is True
    
    def test_schema_validation_failure(self, spark, sample_patient_data):
        """Test schema validation with mismatched schema."""
        from bronze.ingest_clinical_data import BronzeLayerIngestion
        
        bronze = BronzeLayerIngestion(spark, "test-storage", "test-container")
        
        # Create different schema
        different_schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True)
        ])
        
        is_valid = bronze.validate_schema(sample_patient_data, different_schema)
        
        assert is_valid is False


class TestSilverLayerTransformation:
    """Test cases for Silver layer transformation."""
    
    def test_patient_validation(self, spark, sample_patient_data):
        """Test patient data validation rules."""
        from silver.transform_clinical_data import SilverLayerTransformation
        
        silver = SilverLayerTransformation(spark, "test-storage", "test-container")
        
        validated_df = silver.apply_data_quality_rules(sample_patient_data, "patient")
        
        # Check validation columns exist
        assert "healthcare_number_valid" in validated_df.columns
        assert "data_quality_flag" in validated_df.columns
        
        # Verify validation logic
        result = validated_df.collect()
        assert all(row["healthcare_number_valid"] is True for row in result)
    
    def test_deduplication(self, spark, sample_patient_data):
        """Test record deduplication."""
        from silver.transform_clinical_data import SilverLayerTransformation
        
        silver = SilverLayerTransformation(spark, "test-storage", "test-container")
        
        # Add timestamp for ordering
        from pyspark.sql.functions import current_timestamp
        df_with_ts = sample_patient_data.withColumn("_bronze_ingestion_timestamp", current_timestamp())
        
        deduped_df, duplicate_count = silver.deduplicate_records(
            df_with_ts,
            partition_cols=["healthcare_number"],
            order_col="_bronze_ingestion_timestamp"
        )
        
        # Should have removed 1 duplicate
        assert duplicate_count == 1
        assert deduped_df.count() == 3


class TestDataQualityChecks:
    """Test cases for data quality framework."""
    
    def test_completeness_check_pass(self, spark, sample_patient_data):
        """Test completeness check with complete data."""
        from utils.data_quality_checks import DataQualityCheck
        
        dq = DataQualityCheck(spark)
        
        result = dq.check_completeness(
            sample_patient_data,
            required_columns=["healthcare_number"],
            table_name="patients"
        )
        
        assert result["passed"] is True
        assert result["column_results"]["healthcare_number"]["null_count"] == 0
    
    def test_completeness_check_fail(self, spark):
        """Test completeness check with missing values."""
        from utils.data_quality_checks import DataQualityCheck
        
        # Create data with nulls
        data = [
            ("1234567890", "John"),
            (None, "Jane"),  # Missing Healthcare Organization number
        ]
        schema = StructType([
            StructField("healthcare_number", StringType(), True),
            StructField("first_name", StringType(), True)
        ])
        df = spark.createDataFrame(data, schema)
        
        dq = DataQualityCheck(spark)
        
        result = dq.check_completeness(
            df,
            required_columns=["healthcare_number"],
            table_name="patients"
        )
        
        assert result["passed"] is False
        assert result["column_results"]["healthcare_number"]["null_count"] == 1
    
    def test_uniqueness_check(self, spark, sample_patient_data):
        """Test uniqueness check."""
        from utils.data_quality_checks import DataQualityCheck
        
        dq = DataQualityCheck(spark)
        
        result = dq.check_uniqueness(
            sample_patient_data,
            unique_columns=["healthcare_number"],
            table_name="patients"
        )
        
        # Should detect 1 duplicate
        assert result["duplicate_count"] == 1
        assert result["passed"] is False


class TestGoldLayerAggregation:
    """Test cases for Gold layer aggregation."""
    
    def test_dimension_creation(self, spark):
        """Test dimension table creation."""
        # This would test the actual dimension creation logic
        # Placeholder for demonstration
        pass
    
    def test_kpi_calculation(self, spark):
        """Test KPI calculation logic."""
        # This would test KPI aggregation logic
        # Placeholder for demonstration
        pass


# Integration tests
class TestEndToEndPipeline:
    """Integration tests for full pipeline."""
    
    @pytest.mark.integration
    def test_bronze_to_silver_pipeline(self, spark, tmp_path):
        """Test complete Bronze to Silver transformation."""
        # This would test the full pipeline
        # Using tmp_path for temporary file storage
        pass
    
    @pytest.mark.integration
    def test_data_quality_threshold(self, spark):
        """Test that pipeline fails if quality threshold not met."""
        # This would test quality gate enforcement
        pass


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
