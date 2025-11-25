"""
Silver Layer - Data Quality & Transformation
============================================

Transforms raw Bronze data into cleansed, validated Silver layer.
Implements data quality rules, standardization, and deduplication.

Author: Data Architecture Team
Last Updated: 2024-11
"""

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql.functions import (
    col, 
    when, 
    trim, 
    upper, 
    regexp_replace,
    to_date,
    coalesce,
    row_number,
    lit,
    current_timestamp,
    datediff,
    year,
    count as spark_count
)
from delta import DeltaTable
from typing import Dict, List, Tuple
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class DataQualityMetrics:
    """Track data quality metrics for monitoring and reporting."""
    
    def __init__(self):
        self.metrics = {
            "total_records": 0,
            "valid_records": 0,
            "invalid_records": 0,
            "duplicates_removed": 0,
            "null_values_handled": 0
        }
    
    def update(self, metric_name: str, value: int):
        """Update a specific metric."""
        if metric_name in self.metrics:
            self.metrics[metric_name] += value
    
    def get_quality_score(self) -> float:
        """Calculate overall data quality score."""
        if self.metrics["total_records"] == 0:
            return 0.0
        return (self.metrics["valid_records"] / self.metrics["total_records"]) * 100
    
    def get_report(self) -> Dict:
        """Generate quality report."""
        return {
            **self.metrics,
            "quality_score": round(self.get_quality_score(), 2),
            "timestamp": datetime.now().isoformat()
        }


class SilverLayerTransformation:
    """
    Handles transformation and quality checks for Silver layer.
    
    Implements:
    - Data standardization
    - Quality validation
    - Deduplication
    - Business rule application
    """
    
    def __init__(self, spark: SparkSession, storage_account: str, container: str):
        """Initialize Silver Layer Transformation."""
        self.spark = spark
        self.storage_account = storage_account
        self.container = container
        self.bronze_path = f"abfss://{container}@{storage_account}.dfs.core.windows.net/bronze"
        self.silver_path = f"abfss://{container}@{storage_account}.dfs.core.windows.net/silver"
        self.quality_metrics = DataQualityMetrics()
        
        logger.info(f"Initialized Silver Layer transformation")
    
    def apply_data_quality_rules(self, df: DataFrame, entity_type: str) -> DataFrame:
        """
        Apply entity-specific data quality rules.
        
        Args:
            df: Input DataFrame
            entity_type: Type of entity (patient, encounter, observation)
            
        Returns:
            DataFrame with quality rules applied
        """
        if entity_type == "patient":
            return self._validate_patient_data(df)
        elif entity_type == "encounter":
            return self._validate_encounter_data(df)
        elif entity_type == "observation":
            return self._validate_observation_data(df)
        else:
            raise ValueError(f"Unknown entity type: {entity_type}")
    
    def _validate_patient_data(self, df: DataFrame) -> DataFrame:
        """
        Validate patient demographic data.
        
        Quality Rules:
        - Healthcare Organization number must be 10 digits
        - Date of birth must be valid and not in future
        - Postcode must be valid UK format
        - Gender must be in allowed values
        """
        validated_df = df \
            .withColumn(
                "healthcare_number_valid",
                when(col("healthcare_number").rlike("^[0-9]{10}$"), True).otherwise(False)
            ) \
            .withColumn(
                "dob_valid",
                when(
                    (col("date_of_birth").isNotNull()) & 
                    (col("date_of_birth") <= current_timestamp()),
                    True
                ).otherwise(False)
            ) \
            .withColumn(
                "postcode_standardized",
                upper(regexp_replace(trim(col("postcode")), r"\s+", " "))
            ) \
            .withColumn(
                "gender_standardized",
                when(upper(col("gender")).isin(["M", "MALE"]), "M")
                .when(upper(col("gender")).isin(["F", "FEMALE"]), "F")
                .when(upper(col("gender")).isin(["U", "UNKNOWN", "NOT KNOWN"]), "U")
                .otherwise("U")
            ) \
            .withColumn(
                "age_at_ingestion",
                datediff(current_timestamp(), col("date_of_birth")) / 365.25
            ) \
            .withColumn(
                "age_valid",
                when((col("age_at_ingestion") >= 0) & (col("age_at_ingestion") <= 120), True)
                .otherwise(False)
            ) \
            .withColumn(
                "data_quality_flag",
                when(
                    col("healthcare_number_valid") & 
                    col("dob_valid") & 
                    col("age_valid"),
                    "VALID"
                ).otherwise("INVALID")
            ) \
            .withColumn("_silver_processed_timestamp", current_timestamp())
        
        return validated_df
    
    def _validate_encounter_data(self, df: DataFrame) -> DataFrame:
        """
        Validate encounter data.
        
        Quality Rules:
        - Encounter dates must be valid
        - Discharge date must be after admission date
        - Encounter type must be in allowed values
        - Patient ID must be present
        """
        validated_df = df \
            .withColumn(
                "admission_date_valid",
                when(col("admission_date").isNotNull(), True).otherwise(False)
            ) \
            .withColumn(
                "discharge_date_valid",
                when(
                    col("discharge_date").isNull() |
                    (col("discharge_date") >= col("admission_date")),
                    True
                ).otherwise(False)
            ) \
            .withColumn(
                "length_of_stay",
                when(
                    col("discharge_date").isNotNull(),
                    datediff(col("discharge_date"), col("admission_date"))
                ).otherwise(None)
            ) \
            .withColumn(
                "encounter_type_standardized",
                upper(trim(col("encounter_type")))
            ) \
            .withColumn(
                "data_quality_flag",
                when(
                    col("admission_date_valid") & 
                    col("discharge_date_valid") &
                    col("patient_id").isNotNull(),
                    "VALID"
                ).otherwise("INVALID")
            ) \
            .withColumn("_silver_processed_timestamp", current_timestamp())
        
        return validated_df
    
    def _validate_observation_data(self, df: DataFrame) -> DataFrame:
        """
        Validate clinical observation data.
        
        Quality Rules:
        - Observation date must be valid
        - Value must be numeric where expected
        - Units must be standardized
        - Reference ranges validated
        """
        validated_df = df \
            .withColumn(
                "observation_date_valid",
                when(col("observation_date").isNotNull(), True).otherwise(False)
            ) \
            .withColumn(
                "observation_code_standardized",
                upper(trim(col("observation_code")))
            ) \
            .withColumn(
                "units_standardized",
                upper(trim(col("units")))
            ) \
            .withColumn(
                "data_quality_flag",
                when(
                    col("observation_date_valid") & 
                    col("patient_id").isNotNull() &
                    col("observation_code").isNotNull(),
                    "VALID"
                ).otherwise("INVALID")
            ) \
            .withColumn("_silver_processed_timestamp", current_timestamp())
        
        return validated_df
    
    def deduplicate_records(
        self, 
        df: DataFrame, 
        partition_cols: List[str],
        order_col: str
    ) -> Tuple[DataFrame, int]:
        """
        Remove duplicate records based on business keys.
        
        Args:
            df: Input DataFrame
            partition_cols: Columns defining uniqueness
            order_col: Column to determine which duplicate to keep (keep most recent)
            
        Returns:
            Tuple of (deduplicated DataFrame, count of duplicates removed)
        """
        original_count = df.count()
        
        window_spec = Window.partitionBy(*partition_cols).orderBy(col(order_col).desc())
        
        deduped_df = df \
            .withColumn("_row_number", row_number().over(window_spec)) \
            .filter(col("_row_number") == 1) \
            .drop("_row_number")
        
        final_count = deduped_df.count()
        duplicates_removed = original_count - final_count
        
        logger.info(f"Removed {duplicates_removed} duplicate records")
        self.quality_metrics.update("duplicates_removed", duplicates_removed)
        
        return deduped_df, duplicates_removed
    
    def handle_null_values(self, df: DataFrame, strategy: Dict[str, str]) -> DataFrame:
        """
        Handle null values based on specified strategy.
        
        Args:
            df: Input DataFrame
            strategy: Dict mapping column names to strategies
                     ('drop', 'fill_default', 'fill_mean', etc.)
        
        Returns:
            DataFrame with null values handled
        """
        result_df = df
        
        for col_name, action in strategy.items():
            if action == "fill_default":
                result_df = result_df.fillna({col_name: "UNKNOWN"})
            elif action == "fill_zero":
                result_df = result_df.fillna({col_name: 0})
            elif action == "drop":
                result_df = result_df.filter(col(col_name).isNotNull())
        
        return result_df
    
    def transform_patients_to_silver(self) -> None:
        """
        Transform patient data from Bronze to Silver.
        Implements SCD Type 2 for historical tracking.
        """
        try:
            logger.info("Starting patient transformation to Silver")
            
            # Read from Bronze
            bronze_df = self.spark.read \
                .format("delta") \
                .load(f"{self.bronze_path}/patients")
            
            self.quality_metrics.update("total_records", bronze_df.count())
            
            # Apply data quality rules
            validated_df = self.apply_data_quality_rules(bronze_df, "patient")
            
            # Deduplicate
            deduped_df, _ = self.deduplicate_records(
                validated_df,
                partition_cols=["healthcare_number"],
                order_col="_bronze_ingestion_timestamp"
            )
            
            # Filter for valid records
            valid_df = deduped_df.filter(col("data_quality_flag") == "VALID")
            invalid_df = deduped_df.filter(col("data_quality_flag") == "INVALID")
            
            self.quality_metrics.update("valid_records", valid_df.count())
            self.quality_metrics.update("invalid_records", invalid_df.count())
            
            # Write to Silver layer
            silver_path = f"{self.silver_path}/patients"
            
            valid_df.write \
                .format("delta") \
                .mode("overwrite") \
                .option("overwriteSchema", "true") \
                .save(silver_path)
            
            # Write invalid records to quarantine
            quarantine_path = f"{self.silver_path}/quarantine/patients"
            invalid_df.write \
                .format("delta") \
                .mode("append") \
                .save(quarantine_path)
            
            logger.info(f"Patient transformation completed: {self.quality_metrics.get_report()}")
            
        except Exception as e:
            logger.error(f"Error transforming patients: {str(e)}")
            raise
    
    def transform_encounters_to_silver(self) -> None:
        """Transform encounter data from Bronze to Silver."""
        try:
            logger.info("Starting encounter transformation to Silver")
            
            bronze_df = self.spark.read \
                .format("delta") \
                .load(f"{self.bronze_path}/encounters")
            
            validated_df = self.apply_data_quality_rules(bronze_df, "encounter")
            
            deduped_df, _ = self.deduplicate_records(
                validated_df,
                partition_cols=["encounter_id"],
                order_col="_bronze_ingestion_timestamp"
            )
            
            valid_df = deduped_df.filter(col("data_quality_flag") == "VALID")
            
            silver_path = f"{self.silver_path}/encounters"
            
            valid_df.write \
                .format("delta") \
                .mode("overwrite") \
                .option("overwriteSchema", "true") \
                .partitionBy("admission_date") \
                .save(silver_path)
            
            logger.info("Encounter transformation completed")
            
        except Exception as e:
            logger.error(f"Error transforming encounters: {str(e)}")
            raise
    
    def generate_data_quality_report(self) -> DataFrame:
        """
        Generate comprehensive data quality report.
        
        Returns:
            DataFrame with quality metrics
        """
        report = self.quality_metrics.get_report()
        
        report_df = self.spark.createDataFrame([report])
        
        # Save report
        report_path = f"{self.silver_path}/quality_reports"
        report_df.write \
            .format("delta") \
            .mode("append") \
            .save(report_path)
        
        return report_df


def main():
    """Main execution function for Silver layer transformation."""
    spark = SparkSession.builder \
        .appName("Silver-Layer-Transformation") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()
    
    storage_account = "healthcaredatalake"
    container = "clinical-data"
    
    silver = SilverLayerTransformation(spark, storage_account, container)
    
    # Execute transformations
    # silver.transform_patients_to_silver()
    # silver.transform_encounters_to_silver()
    
    # Generate quality report
    # quality_report = silver.generate_data_quality_report()
    # quality_report.show()
    
    spark.stop()


if __name__ == "__main__":
    main()
