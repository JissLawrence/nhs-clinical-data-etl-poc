"""
Data Quality Framework
======================

Comprehensive data quality checks and monitoring.

Author: Data Architecture Team
Last Updated: 2024-11
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, count, sum as spark_sum, when, 
    isnan, isnull, countDistinct
)
from typing import Dict, List, Tuple
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class DataQualityCheck:
    """
    Implements comprehensive data quality framework.
    
    Quality Dimensions:
    - Completeness: Are all expected values present?
    - Accuracy: Are values within expected ranges?
    - Consistency: Are values standardized?
    - Uniqueness: Are there unexpected duplicates?
    - Timeliness: Is data fresh enough?
    """
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.quality_results = []
    
    def check_completeness(
        self, 
        df: DataFrame, 
        required_columns: List[str],
        table_name: str
    ) -> Dict:
        """
        Check completeness of required columns.
        
        Args:
            df: DataFrame to check
            required_columns: List of columns that must not be null
            table_name: Name of table being checked
            
        Returns:
            Dict with completeness metrics
        """
        total_rows = df.count()
        results = {
            "table_name": table_name,
            "check_type": "completeness",
            "total_rows": total_rows,
            "column_results": {}
        }
        
        for column in required_columns:
            null_count = df.filter(col(column).isNull()).count()
            null_percentage = (null_count / total_rows) * 100 if total_rows > 0 else 0
            
            results["column_results"][column] = {
                "null_count": null_count,
                "null_percentage": round(null_percentage, 2),
                "is_complete": null_count == 0
            }
        
        overall_complete = all(
            r["is_complete"] for r in results["column_results"].values()
        )
        results["passed"] = overall_complete
        
        logger.info(f"Completeness check for {table_name}: {'PASSED' if overall_complete else 'FAILED'}")
        self.quality_results.append(results)
        
        return results
    
    def check_uniqueness(
        self,
        df: DataFrame,
        unique_columns: List[str],
        table_name: str
    ) -> Dict:
        """
        Check uniqueness of specified column combinations.
        
        Args:
            df: DataFrame to check
            unique_columns: Columns that should be unique together
            table_name: Name of table being checked
            
        Returns:
            Dict with uniqueness metrics
        """
        total_rows = df.count()
        distinct_rows = df.select(unique_columns).distinct().count()
        duplicate_count = total_rows - distinct_rows
        
        results = {
            "table_name": table_name,
            "check_type": "uniqueness",
            "total_rows": total_rows,
            "distinct_rows": distinct_rows,
            "duplicate_count": duplicate_count,
            "duplicate_percentage": round((duplicate_count / total_rows) * 100, 2) if total_rows > 0 else 0,
            "passed": duplicate_count == 0
        }
        
        logger.info(f"Uniqueness check for {table_name}: {'PASSED' if results['passed'] else 'FAILED'}")
        self.quality_results.append(results)
        
        return results
    
    def check_value_ranges(
        self,
        df: DataFrame,
        range_rules: Dict[str, Tuple[float, float]],
        table_name: str
    ) -> Dict:
        """
        Check if numeric values fall within expected ranges.
        
        Args:
            df: DataFrame to check
            range_rules: Dict mapping column names to (min, max) tuples
            table_name: Name of table being checked
            
        Returns:
            Dict with range check results
        """
        total_rows = df.count()
        results = {
            "table_name": table_name,
            "check_type": "value_ranges",
            "total_rows": total_rows,
            "column_results": {}
        }
        
        for column, (min_val, max_val) in range_rules.items():
            out_of_range_count = df.filter(
                (col(column) < min_val) | (col(column) > max_val)
            ).count()
            
            results["column_results"][column] = {
                "expected_range": f"{min_val} to {max_val}",
                "out_of_range_count": out_of_range_count,
                "out_of_range_percentage": round((out_of_range_count / total_rows) * 100, 2),
                "is_valid": out_of_range_count == 0
            }
        
        overall_valid = all(
            r["is_valid"] for r in results["column_results"].values()
        )
        results["passed"] = overall_valid
        
        logger.info(f"Range check for {table_name}: {'PASSED' if overall_valid else 'FAILED'}")
        self.quality_results.append(results)
        
        return results
    
    def check_referential_integrity(
        self,
        df_child: DataFrame,
        df_parent: DataFrame,
        child_key: str,
        parent_key: str,
        table_name: str
    ) -> Dict:
        """
        Check referential integrity between tables.
        
        Args:
            df_child: Child table DataFrame
            df_parent: Parent table DataFrame
            child_key: Foreign key column in child table
            parent_key: Primary key column in parent table
            table_name: Name of child table being checked
            
        Returns:
            Dict with referential integrity results
        """
        # Find orphaned records (child records without parent)
        orphaned = df_child.join(
            df_parent.select(col(parent_key).alias("parent_key")),
            col(child_key) == col("parent_key"),
            "left_anti"
        )
        
        orphaned_count = orphaned.count()
        total_child_rows = df_child.count()
        
        results = {
            "table_name": table_name,
            "check_type": "referential_integrity",
            "child_key": child_key,
            "parent_key": parent_key,
            "total_child_rows": total_child_rows,
            "orphaned_records": orphaned_count,
            "orphaned_percentage": round((orphaned_count / total_child_rows) * 100, 2) if total_child_rows > 0 else 0,
            "passed": orphaned_count == 0
        }
        
        logger.info(f"Referential integrity check for {table_name}: {'PASSED' if results['passed'] else 'FAILED'}")
        self.quality_results.append(results)
        
        return results
    
    def check_freshness(
        self,
        df: DataFrame,
        timestamp_column: str,
        max_age_hours: int,
        table_name: str
    ) -> Dict:
        """
        Check if data is fresh enough.
        
        Args:
            df: DataFrame to check
            timestamp_column: Column containing timestamps
            max_age_hours: Maximum allowed age in hours
            table_name: Name of table being checked
            
        Returns:
            Dict with freshness results
        """
        from pyspark.sql.functions import current_timestamp, unix_timestamp
        
        latest_record = df.agg({timestamp_column: "max"}).collect()[0][0]
        
        if latest_record:
            age_seconds = (datetime.now() - latest_record).total_seconds()
            age_hours = age_seconds / 3600
            is_fresh = age_hours <= max_age_hours
        else:
            age_hours = None
            is_fresh = False
        
        results = {
            "table_name": table_name,
            "check_type": "freshness",
            "latest_record_timestamp": str(latest_record) if latest_record else None,
            "age_hours": round(age_hours, 2) if age_hours else None,
            "max_age_hours": max_age_hours,
            "passed": is_fresh
        }
        
        logger.info(f"Freshness check for {table_name}: {'PASSED' if is_fresh else 'FAILED'}")
        self.quality_results.append(results)
        
        return results
    
    def generate_quality_report(self) -> DataFrame:
        """
        Generate comprehensive quality report from all checks.
        
        Returns:
            DataFrame containing quality report
        """
        if not self.quality_results:
            logger.warning("No quality checks performed yet")
            return None
        
        # Convert results to DataFrame
        report_df = self.spark.createDataFrame(self.quality_results)
        
        # Calculate summary statistics
        total_checks = len(self.quality_results)
        passed_checks = sum(1 for r in self.quality_results if r.get("passed", False))
        quality_score = (passed_checks / total_checks) * 100 if total_checks > 0 else 0
        
        logger.info(f"Quality Report Summary:")
        logger.info(f"  Total Checks: {total_checks}")
        logger.info(f"  Passed: {passed_checks}")
        logger.info(f"  Failed: {total_checks - passed_checks}")
        logger.info(f"  Quality Score: {quality_score:.2f}%")
        
        return report_df
    
    def run_standard_checks(
        self,
        df: DataFrame,
        table_name: str,
        config: Dict
    ) -> bool:
        """
        Run standard set of quality checks based on configuration.
        
        Args:
            df: DataFrame to check
            table_name: Name of table
            config: Configuration dict with check parameters
            
        Returns:
            True if all checks pass, False otherwise
        """
        all_passed = True
        
        # Completeness check
        if "required_columns" in config:
            result = self.check_completeness(df, config["required_columns"], table_name)
            all_passed = all_passed and result["passed"]
        
        # Uniqueness check
        if "unique_columns" in config:
            result = self.check_uniqueness(df, config["unique_columns"], table_name)
            all_passed = all_passed and result["passed"]
        
        # Range checks
        if "range_rules" in config:
            result = self.check_value_ranges(df, config["range_rules"], table_name)
            all_passed = all_passed and result["passed"]
        
        # Freshness check
        if "freshness_check" in config:
            freshness_config = config["freshness_check"]
            result = self.check_freshness(
                df,
                freshness_config["timestamp_column"],
                freshness_config["max_age_hours"],
                table_name
            )
            all_passed = all_passed and result["passed"]
        
        return all_passed


def example_usage():
    """Example of how to use the DataQualityCheck framework."""
    
    spark = SparkSession.builder \
        .appName("Data-Quality-Checks") \
        .getOrCreate()
    
    dq = DataQualityCheck(spark)
    
    # Example: Check patient data
    # patients_df = spark.read.format("delta").load("/path/to/patients")
    
    # patient_config = {
    #     "required_columns": ["healthcare_number", "date_of_birth", "gender"],
    #     "unique_columns": ["healthcare_number"],
    #     "range_rules": {
    #         "age": (0, 120)
    #     },
    #     "freshness_check": {
    #         "timestamp_column": "_bronze_ingestion_timestamp",
    #         "max_age_hours": 24
    #     }
    # }
    
    # all_passed = dq.run_standard_checks(patients_df, "patients", patient_config)
    
    # Generate report
    # report_df = dq.generate_quality_report()
    # report_df.show(truncate=False)
    
    spark.stop()


if __name__ == "__main__":
    example_usage()
