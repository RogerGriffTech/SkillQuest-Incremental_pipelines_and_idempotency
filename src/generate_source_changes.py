from datetime import date, datetime
from decimal import Decimal

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.common import create_spark_session
from src.generate_source import SOURCE_PATH, SCHEMA


UPDATED_MOVEMENT_ID = "MOV000001"
LATE_MOVEMENT_ID = "MOV000801"


def main():
    spark = create_spark_session("GenerateInventorySourceChanges")

    try:
        print("\nBig Data Delicacies - Source Changes")

        source_table = DeltaTable.forPath(
            spark, str(SOURCE_PATH)
        )

        source_df = source_table.toDF()
        source_count_before = source_df.count()

        print(f"\nSource records before: {source_count_before}")

        # 1. Retrieve the existing salmon delivery
        original_record = source_df.filter(
            F.col("movement_id") == UPDATED_MOVEMENT_ID
        )

        if original_record.count() != 1:
            raise ValueError(
                "Expected exactly one original movement record."
            )

        print("\nOriginal salmon delivery:")
        original_record.show(truncate=False)

        # 2. Correct the existing delivery quantity
        updated_record = (
            original_record
            .withColumn(
                "quantity",
                F.lit(Decimal("30.00")).cast("decimal(10,2)")
            )
            .withColumn(
                "updated_at",
                F.lit("2026-12-09 09:00:00").cast("timestamp_ntz")
            )
        )

        # 3. Create the late-arriving tomato delivery
        late_records = [
            (
                LATE_MOVEMENT_ID,
                "ING006",
                "Tomatoes",
                "Produce",
                "DELIVERY",
                Decimal("25.00"),
                "KG",
                date(2026, 12, 5),
                datetime(2026, 12, 9, 10, 0, 0),
                datetime(2026, 12, 9, 10, 0, 0)
            )
        ]

        late_record = spark.createDataFrame(
            late_records,
            schema=SCHEMA
        )

        # 4. Combine the source changes
        changes_df = updated_record.unionByName(late_record)

        print("\nProposed source changes:")
        changes_df.show(truncate=False)

        # 5. Apply changes to the source Delta table
        (
            source_table.alias("target")
            .merge(
                changes_df.alias("source"),
                "target.movement_id = source.movement_id"
            )
            .whenMatchedUpdateAll(
                condition="source.updated_at > target.updated_at"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        # 6. Retrieve MERGE metrics
        merge_metrics = (
            source_table.history(1)
            .select("operationMetrics")
            .first()["operationMetrics"]
        )

        print("\n--- Source MERGE Results ---")

        print(
            f"Inserted records: "
            f"{merge_metrics.get('numTargetRowsInserted', 'N/A')}"
        )

        print(
            f"Updated records: "
            f"{merge_metrics.get('numTargetRowsUpdated', 'N/A')}"
        )

        # 7. Read the updated source table
        source_df = source_table.toDF()
        source_count_after = source_df.count()

        print(f"\nSource records before: {source_count_before}")
        print(f"Source records after: {source_count_after}")

        print("\nChanged source records:")

        source_df.filter(
            F.col("movement_id").isin(
                UPDATED_MOVEMENT_ID,
                LATE_MOVEMENT_ID
            )
        ).orderBy("movement_id").show(truncate=False)

        # 8. Validate source record uniqueness
        duplicate_ids = (
            source_df.groupBy("movement_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        print(f"\nDuplicate movement IDs: {duplicate_ids}")

        assert source_count_after == 801
        assert duplicate_ids == 0

        print("\nSource changes generated successfully!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()