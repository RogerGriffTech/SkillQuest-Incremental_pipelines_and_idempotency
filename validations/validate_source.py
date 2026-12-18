from datetime import date

from pyspark.sql import functions as F

from src.common import create_spark_session
from src.generate_source import SOURCE_PATH


def main():

    spark = create_spark_session("ValidateInventorySource")

    try:

        df = spark.read.format("delta").load(str(SOURCE_PATH))

        print("\nBig Data Delicacies - Source Data Validation")

        # 1. Record count and uniqueness
        print("\n--- Record Count and Uniqueness ---")

        total_records = df.count()

        unique_movements = df.select("movement_id").distinct().count()

        duplicate_movements = total_records - unique_movements

        unique_ingredients = df.select("ingredient_id").distinct().count()

        print(f"Total records: {total_records}")
        print(f"Unique movement IDs: {unique_movements}")
        print(f"Duplicate movement IDs: {duplicate_movements}")
        print(f"Unique ingredients: {unique_ingredients}")

        assert total_records == 700
        assert unique_movements == 700
        assert duplicate_movements == 0
        assert unique_ingredients == 20

        # 2. Date range
        print("\n--- Movement Date Range ---")

        date_range = df.agg(
            F.min("movement_date").alias("earliest_date"),
            F.max("movement_date").alias("latest_date")
        ).first()

        print(f"Earliest date: {date_range['earliest_date']}")
        print(f"Latest date: {date_range['latest_date']}")

        assert date_range["earliest_date"] == date(2026, 12, 1)
        assert date_range["latest_date"] == date(2026, 12, 7)

        # 3. Daily record counts
        print("\n--- Daily Record Counts ---")

        daily_counts = (
            df.groupBy("movement_date")
            .count()
            .orderBy("movement_date")
        )

        daily_counts.show()

        assert daily_counts.count() == 7
        assert daily_counts.filter(F.col("count") != 100).count() == 0

        # 4. Null validation
        print("\n--- Null Validation ---")

        null_counts = df.select([
            F.count(
                F.when(F.col(column).isNull(), 1)
            ).alias(column)
            for column in df.columns
        ])

        null_counts.show(truncate=False)

        assert sum(null_counts.first()) == 0

        # 5. Movement type distribution
        print("\n--- Movement Type Distribution ---")

        (
            df.groupBy("movement_type")
            .count()
            .withColumn(
                "percentage",
                F.round(F.col("count") / total_records * 100, 2)
            )
            .orderBy(F.desc("count"))
            .show()
        )

        valid_types = [
            "DELIVERY",
            "CONSUMPTION",
            "WASTE",
            "ADJUSTMENT"
        ]

        invalid_types = df.filter(
            ~F.col("movement_type").isin(valid_types)
        ).count()

        print(f"Invalid movement types: {invalid_types}")

        assert invalid_types == 0

        # 6. Quantity validation
        print("\n--- Quantity Validation ---")

        invalid_quantities = df.filter(
            (
                (F.col("movement_type") == "DELIVERY")
                & (F.col("quantity") <= 0)
            )
            |
            (
                F.col("movement_type").isin("CONSUMPTION", "WASTE")
                & (F.col("quantity") >= 0)
            )
            |
            (F.col("quantity") == 0)
        ).count()

        print(f"Invalid quantities: {invalid_quantities}")

        assert invalid_quantities == 0

        # 7. Timestamp validation
        print("\n--- Timestamp Validation ---")

        df.agg(
            F.min("created_at").alias("earliest_created_at"),
            F.max("created_at").alias("latest_created_at"),
            F.min("updated_at").alias("earliest_updated_at"),
            F.max("updated_at").alias("latest_updated_at")
        ).show(truncate=False)

        timestamp_mismatches = df.filter(
            (F.col("created_at") != F.col("updated_at"))
            |
            (F.to_date("created_at") != F.col("movement_date"))
        ).count()

        print(f"Timestamp mismatches: {timestamp_mismatches}")

        assert timestamp_mismatches == 0

        print("\nAll source data validations passed!")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()