from pyspark.sql import functions as F

from src.common import create_spark_session
from src.generate_source import SOURCE_PATH
from src.initialize_target import TARGET_PATH


def main():

    spark = create_spark_session("ValidateInventoryTarget")

    try:

        print("\nBig Data Delicacies - Target Validation")

        source_df = (
            spark.read
            .format("delta")
            .load(str(SOURCE_PATH))
        )

        target_df = (
            spark.read
            .format("delta")
            .load(str(TARGET_PATH))
        )

        # 1. Row count validation
        source_count = source_df.count()
        target_count = target_df.count()

        print("\n--- Row Count Validation ---")

        print(f"Source records: {source_count}")
        print(f"Target records: {target_count}")

        # 2. Schema validation
        schema_match = source_df.schema == target_df.schema

        print("\n--- Schema Validation ---")

        print(f"Source and target schemas match: {schema_match}")

        # 3. Uniqueness validation
        unique_ids = (
            target_df.select("movement_id")
            .distinct()
            .count()
        )

        duplicate_ids = target_count - unique_ids

        null_ids = target_df.filter(
            F.col("movement_id").isNull()
        ).count()

        print("\n--- Uniqueness Validation ---")

        print(f"Unique movement IDs: {unique_ids}")
        print(f"Duplicate movement IDs: {duplicate_ids}")
        print(f"Null movement IDs: {null_ids}")

        # 4. Missing and unexpected records
        missing_records = (
            source_df.join(
                target_df,
                on="movement_id",
                how="left_anti"
            ).count()
        )

        unexpected_records = (
            target_df.join(
                source_df,
                on="movement_id",
                how="left_anti"
            ).count()
        )

        print("\n--- Record Completeness Validation ---")

        print(f"Missing target records: {missing_records}")
        print(f"Unexpected target records: {unexpected_records}")

        # 5. Full record comparison
        source_only = (
            source_df.exceptAll(target_df).count()
        )

        target_only = (
            target_df.exceptAll(source_df).count()
        )

        print("\n--- Full Record Comparison ---")

        print(f"Source rows not matched exactly: {source_only}")
        print(f"Target rows not matched exactly: {target_only}")

        # 6. Daily record distribution
        print("\n--- Target Records by Movement Date ---")

        (
            target_df.groupBy("movement_date")
            .count()
            .orderBy("movement_date")
            .show()
        )

        # 7. Final assertions
        assert source_count == target_count, "Row count mismatch"
        assert schema_match, "Schema mismatch"
        assert duplicate_ids == 0, "Duplicate movement IDs found"
        assert null_ids == 0, "Null movement IDs found"
        assert missing_records == 0, "Missing target records"
        assert unexpected_records == 0, "Unexpected target records"
        assert source_only == 0, "Source content mismatch"
        assert target_only == 0, "Target content mismatch"

        print("\nAll target data validations passed!")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()