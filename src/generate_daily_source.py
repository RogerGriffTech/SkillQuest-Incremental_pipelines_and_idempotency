from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.common import create_spark_session

from src.generate_source import (
    generate_records,
    SOURCE_PATH,
    SCHEMA
)


DAILY_DATE = date(2026, 12, 8)
STARTING_MOVEMENT_NUMBER = 701
DAILY_RANDOM_SEED = 43


def main():

    spark = create_spark_session("GenerateDailyInventorySource")

    try:

        print("\nBig Data Delicacies - Daily Source Generation")

        # 1. Generate daily inventory movements
        records = generate_records(
            start_date=DAILY_DATE,
            num_days=1,
            starting_movement_number=STARTING_MOVEMENT_NUMBER,
            random_seed=DAILY_RANDOM_SEED
        )

        daily_df = spark.createDataFrame(
            records,
            schema=SCHEMA
        )

        print(f"\nMovement date: {DAILY_DATE}")
        print(f"Generated daily records: {len(records)}")

        # 2. Retrieve the existing source table
        source_table = DeltaTable.forPath(
            spark,
            str(SOURCE_PATH)
        )

        source_count_before = source_table.toDF().count()

        print(f"Source records before: {source_count_before}")

        # 3. Insert only new movement IDs
        (
            source_table.alias("target")
            .merge(
                daily_df.alias("source"),
                "target.movement_id = source.movement_id"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        # 4. Retrieve updated source records
        source_df = source_table.toDF()

        source_count_after = source_df.count()

        print(f"Source records after: {source_count_after}")

        print(
            f"New records inserted: "
            f"{source_count_after - source_count_before}"
        )

        # 5. Validate daily records
        daily_source_df = source_df.filter(
            F.col("movement_date") == F.lit(DAILY_DATE)
        )

        daily_count = daily_source_df.count()

        duplicate_ids = (
            source_df.groupBy("movement_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        print(f"\nDaily movement records: {daily_count}")
        print(f"Duplicate movement IDs: {duplicate_ids}")

        print("\nDaily movement ID and timestamp ranges:")

        daily_source_df.agg(
            F.min("movement_id").alias("first_movement_id"),
            F.max("movement_id").alias("last_movement_id"),
            F.min("updated_at").alias("min_updated_at"),
            F.max("updated_at").alias("max_updated_at")
        ).show(truncate=False)

        print("\nSource records by movement date:")

        (
            source_df.groupBy("movement_date")
            .count()
            .orderBy("movement_date")
            .show()
        )

        assert daily_count == len(records)
        assert duplicate_ids == 0

        print("\nDaily source generation completed successfully!")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()