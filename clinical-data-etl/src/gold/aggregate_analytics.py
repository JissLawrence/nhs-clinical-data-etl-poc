"""
Gold Layer - Business-Ready Analytics
=====================================

Creates aggregated, business-ready datasets for analytics and reporting.
Implements star schema and business metrics.

Author: Data Architecture Team
Last Updated: 2024-11
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, 
    count, 
    sum as spark_sum,
    avg,
    max as spark_max,
    min as spark_min,
    datediff,
    when,
    current_date,
    date_format,
    year,
    month,
    dayofweek,
    window,
    rank,
    dense_rank,
    lag,
    lead
)
from pyspark.sql.window import Window
from delta import DeltaTable
from typing import Dict, List
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class GoldLayerAggregation:
    """
    Creates business-ready aggregations and dimensional models.
    
    Implements:
    - Fact tables with metrics
    - Dimension tables
    - Pre-aggregated views
    - Business KPIs
    """
    
    def __init__(self, spark: SparkSession, storage_account: str, container: str):
        """Initialize Gold Layer Aggregation."""
        self.spark = spark
        self.storage_account = storage_account
        self.container = container
        self.silver_path = f"abfss://{container}@{storage_account}.dfs.core.windows.net/silver"
        self.gold_path = f"abfss://{container}@{storage_account}.dfs.core.windows.net/gold"
        
        logger.info("Initialized Gold Layer aggregation")
    
    def create_dim_patient(self) -> None:
        """
        Create patient dimension table.
        
        Contains:
        - Patient demographics
        - Current attributes
        - Derived attributes (age bands, etc.)
        """
        try:
            logger.info("Creating dim_patient")
            
            patients_df = self.spark.read \
                .format("delta") \
                .load(f"{self.silver_path}/patients")
            
            dim_patient = patients_df.select(
                col("healthcare_number").alias("patient_key"),
                col("healthcare_number"),
                col("first_name"),
                col("last_name"),
                col("date_of_birth"),
                col("gender_standardized").alias("gender"),
                col("postcode_standardized").alias("postcode"),
                col("age_at_ingestion").alias("age"),
                when(col("age_at_ingestion") < 18, "Child")
                    .when(col("age_at_ingestion") < 65, "Adult")
                    .when(col("age_at_ingestion") >= 65, "Senior")
                    .otherwise("Unknown").alias("age_band"),
                col("_silver_processed_timestamp").alias("last_updated")
            )
            
            # Write dimension
            dim_path = f"{self.gold_path}/dimensions/dim_patient"
            dim_patient.write \
                .format("delta") \
                .mode("overwrite") \
                .option("overwriteSchema", "true") \
                .save(dim_path)
            
            logger.info(f"Created dim_patient with {dim_patient.count()} records")
            
        except Exception as e:
            logger.error(f"Error creating dim_patient: {str(e)}")
            raise
    
    def create_dim_date(self, start_year: int = 2020, end_year: int = 2030) -> None:
        """
        Create date dimension table.
        
        Args:
            start_year: Start year for dimension
            end_year: End year for dimension
        """
        try:
            logger.info("Creating dim_date")
            
            from datetime import date, timedelta
            
            # Generate date range
            start_date = date(start_year, 1, 1)
            end_date = date(end_year, 12, 31)
            
            dates = []
            current = start_date
            while current <= end_date:
                dates.append((current,))
                current += timedelta(days=1)
            
            # Create DataFrame
            date_df = self.spark.createDataFrame(dates, ["date"])
            
            # Add date attributes
            dim_date = date_df.select(
                date_format(col("date"), "yyyyMMdd").cast("int").alias("date_key"),
                col("date"),
                year(col("date")).alias("year"),
                month(col("date")).alias("month"),
                dayofweek(col("date")).alias("day_of_week"),
                date_format(col("date"), "MMMM").alias("month_name"),
                date_format(col("date"), "EEEE").alias("day_name"),
                when(dayofweek(col("date")).isin([1, 7]), True).otherwise(False).alias("is_weekend"),
                when(
                    (month(col("date")) == 12) & ((dayofweek(col("date")) >= 25) | (dayofweek(col("date")) <= 26)) |
                    (month(col("date")) == 1) & (dayofweek(col("date")) == 1),
                    True
                ).otherwise(False).alias("is_uk_holiday")
            )
            
            dim_path = f"{self.gold_path}/dimensions/dim_date"
            dim_date.write \
                .format("delta") \
                .mode("overwrite") \
                .option("overwriteSchema", "true") \
                .save(dim_path)
            
            logger.info(f"Created dim_date with {dim_date.count()} records")
            
        except Exception as e:
            logger.error(f"Error creating dim_date: {str(e)}")
            raise
    
    def create_fact_encounters(self) -> None:
        """
        Create encounter fact table with metrics.
        
        Contains:
        - Encounter events
        - Key measurements (length of stay, etc.)
        - Foreign keys to dimensions
        """
        try:
            logger.info("Creating fact_encounters")
            
            encounters_df = self.spark.read \
                .format("delta") \
                .load(f"{self.silver_path}/encounters")
            
            patients_df = self.spark.read \
                .format("delta") \
                .load(f"{self.silver_path}/patients")
            
            # Join with patient dimension
            fact_encounters = encounters_df.join(
                patients_df.select("healthcare_number", "age_at_ingestion"),
                encounters_df.patient_id == patients_df.healthcare_number,
                "left"
            ).select(
                col("encounter_id").alias("encounter_key"),
                col("patient_id").alias("patient_key"),
                date_format(col("admission_date"), "yyyyMMdd").cast("int").alias("admission_date_key"),
                date_format(col("discharge_date"), "yyyyMMdd").cast("int").alias("discharge_date_key"),
                col("encounter_type_standardized").alias("encounter_type"),
                col("admission_date"),
                col("discharge_date"),
                col("length_of_stay"),
                when(col("length_of_stay") > 7, True).otherwise(False).alias("is_long_stay"),
                col("age_at_ingestion").alias("patient_age_at_encounter"),
                current_date().alias("load_date")
            )
            
            fact_path = f"{self.gold_path}/facts/fact_encounters"
            fact_encounters.write \
                .format("delta") \
                .mode("overwrite") \
                .option("overwriteSchema", "true") \
                .partitionBy("admission_date_key") \
                .save(fact_path)
            
            logger.info(f"Created fact_encounters with {fact_encounters.count()} records")
            
        except Exception as e:
            logger.error(f"Error creating fact_encounters: {str(e)}")
            raise
    
    def create_kpi_daily_admissions(self) -> None:
        """
        Create daily admissions KPI aggregate.
        
        Metrics:
        - Total admissions per day
        - Emergency vs planned
        - Average age of patients
        - Weekend vs weekday patterns
        """
        try:
            logger.info("Creating KPI: daily_admissions")
            
            encounters_df = self.spark.read \
                .format("delta") \
                .load(f"{self.gold_path}/facts/fact_encounters")
            
            daily_admissions = encounters_df.groupBy(
                col("admission_date_key"),
                col("admission_date")
            ).agg(
                count("*").alias("total_admissions"),
                count(when(col("encounter_type") == "EMERGENCY", 1)).alias("emergency_admissions"),
                count(when(col("encounter_type") == "ELECTIVE", 1)).alias("elective_admissions"),
                avg("patient_age_at_encounter").alias("avg_patient_age"),
                avg("length_of_stay").alias("avg_length_of_stay"),
                count(when(col("is_long_stay") == True, 1)).alias("long_stay_count")
            ).orderBy("admission_date")
            
            kpi_path = f"{self.gold_path}/kpis/daily_admissions"
            daily_admissions.write \
                .format("delta") \
                .mode("overwrite") \
                .option("overwriteSchema", "true") \
                .save(kpi_path)
            
            logger.info("Created KPI: daily_admissions")
            
        except Exception as e:
            logger.error(f"Error creating daily_admissions KPI: {str(e)}")
            raise
    
    def create_kpi_bed_occupancy(self) -> None:
        """
        Create bed occupancy KPI for capacity planning.
        
        Calculates occupied beds per day considering overlapping stays.
        """
        try:
            logger.info("Creating KPI: bed_occupancy")
            
            encounters_df = self.spark.read \
                .format("delta") \
                .load(f"{self.gold_path}/facts/fact_encounters")
            
            # Filter for encounters with discharge dates
            completed_encounters = encounters_df.filter(
                col("discharge_date").isNotNull()
            )
            
            # Generate all dates in the date range
            from datetime import datetime, timedelta
            
            min_date = completed_encounters.agg({"admission_date": "min"}).collect()[0][0]
            max_date = completed_encounters.agg({"discharge_date": "max"}).collect()[0][0]
            
            if min_date and max_date:
                date_range = []
                current = min_date
                while current <= max_date:
                    date_range.append((current,))
                    current += timedelta(days=1)
                
                dates_df = self.spark.createDataFrame(date_range, ["occupancy_date"])
                
                # Calculate occupancy for each date
                bed_occupancy = dates_df.join(
                    completed_encounters,
                    (dates_df.occupancy_date >= completed_encounters.admission_date) &
                    (dates_df.occupancy_date <= completed_encounters.discharge_date),
                    "left"
                ).groupBy("occupancy_date").agg(
                    count("encounter_key").alias("beds_occupied"),
                    count(when(col("encounter_type") == "EMERGENCY", 1)).alias("emergency_beds"),
                    count(when(col("encounter_type") == "ELECTIVE", 1)).alias("elective_beds")
                ).orderBy("occupancy_date")
                
                kpi_path = f"{self.gold_path}/kpis/bed_occupancy"
                bed_occupancy.write \
                    .format("delta") \
                    .mode("overwrite") \
                    .option("overwriteSchema", "true") \
                    .save(kpi_path)
                
                logger.info("Created KPI: bed_occupancy")
            
        except Exception as e:
            logger.error(f"Error creating bed_occupancy KPI: {str(e)}")
            raise
    
    def create_kpi_patient_demographics(self) -> None:
        """
        Create patient demographics summary for reporting.
        """
        try:
            logger.info("Creating KPI: patient_demographics")
            
            patients_df = self.spark.read \
                .format("delta") \
                .load(f"{self.gold_path}/dimensions/dim_patient")
            
            demographics = patients_df.groupBy(
                col("age_band"),
                col("gender")
            ).agg(
                count("*").alias("patient_count")
            ).orderBy("age_band", "gender")
            
            kpi_path = f"{self.gold_path}/kpis/patient_demographics"
            demographics.write \
                .format("delta") \
                .mode("overwrite") \
                .option("overwriteSchema", "true") \
                .save(kpi_path)
            
            logger.info("Created KPI: patient_demographics")
            
        except Exception as e:
            logger.error(f"Error creating patient_demographics KPI: {str(e)}")
            raise
    
    def create_all_gold_tables(self) -> None:
        """Execute all Gold layer transformations."""
        logger.info("Starting Gold layer transformations")
        
        # Create dimensions
        self.create_dim_patient()
        self.create_dim_date()
        
        # Create facts
        self.create_fact_encounters()
        
        # Create KPIs
        self.create_kpi_daily_admissions()
        self.create_kpi_bed_occupancy()
        self.create_kpi_patient_demographics()
        
        logger.info("Completed all Gold layer transformations")


def main():
    """Main execution function for Gold layer."""
    spark = SparkSession.builder \
        .appName("Gold-Layer-Aggregation") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()
    
    storage_account = "healthcaredatalake"
    container = "clinical-data"
    
    gold = GoldLayerAggregation(spark, storage_account, container)
    
    # Execute all transformations
    # gold.create_all_gold_tables()
    
    spark.stop()


if __name__ == "__main__":
    main()
