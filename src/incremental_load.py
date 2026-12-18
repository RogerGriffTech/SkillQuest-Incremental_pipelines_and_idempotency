
import argparse

from datetime import datetime, timezone

from pyspark.sql import functions as F
from delta.tables import DeltaTable

from src.common import create_spark_session
from src.generate_source import SOURCE_PATH
from src.initialize_watermark import WATERMARK_PATH, PIPELINE_NAME
from src.initialize_target import TARGET_PATH


def get_last_watermark(spark):

    watermark_df = (
        spark.read
        .format("delta")
        .load(str(WATERMARK_PATH))
        .filter(F.col("pipeline_name") == PIPELINE_NAME)
    )

    records = watermark_df.select(
        F.col("last_watermark")
        .cast("string")
        .alias("last_watermark")
    ).collect()

    if len(records) != 1:
        raise ValueError(
            "Expected exactly one watermark record for the pipeline."
        )

    last_watermark = records[0]["last_watermark"]

    if last_watermark is None:
        raise ValueError("Last watermark cannot be NULL.")

    return datetime.fromisoformat(last_watermark)


def read_source_snapshot(spark):

    source_table = DeltaTable.forPath(
        spark,
        str(SOURCE_PATH)
    )

    source_version = (
        source_table.history(1)
        .select("version")
        .first()["version"]
    )

    print(f"Source Delta version: {source_version}")

    return (
        spark.read
        .format("delta")
        .option("versionAsOf", source_version)
        .load(str(SOURCE_PATH))
    )


def get_upper_watermark(source_df):

    return (
        source_df.agg(
            F.max("updated_at").alias("upper_watermark")
        )
        .first()["upper_watermark"]
    )


def extract_incremental_records(
    source_df,
    lower_watermark,
    upper_watermark
):

    return source_df.filter(
        (
            F.col("updated_at")
            > F.lit(
                lower_watermark.isoformat(sep=" ")
            ).cast("timestamp_ntz")
        )
        &
        (
            F.col("updated_at")
            <= F.lit(
                upper_watermark.isoformat(sep=" ")
            ).cast("timestamp_ntz")
        )
    )


def merge_into_target(spark, incremental_df):

    target_table = DeltaTable.forPath(
        spark,
        str(TARGET_PATH)
    )

    target_count_before = target_table.toDF().count()

    print("\n--- Delta MERGE ---")

    print(f"Target row count before MERGE: {target_count_before}")

    # Validate incoming MERGE keys and timestamps
    invalid_keys = incremental_df.filter(
        F.col("movement_id").isNull()
        | F.col("updated_at").isNull()
    ).count()

    if invalid_keys > 0:
        raise ValueError(
            "Incoming records contain invalid MERGE keys or timestamps."
        )

    # Validate incoming key uniqueness
    duplicate_keys = (
        incremental_df.groupBy("movement_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicate_keys > 0:
        raise ValueError(
            "Duplicate movement IDs detected in source batch."
        )

    # Execute MERGE
    (
        target_table.alias("target")
        .merge(
            incremental_df.alias("source"),
            "target.movement_id = source.movement_id"
        )
        .whenMatchedUpdateAll(
            condition="source.updated_at > target.updated_at"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    # Retrieve Delta MERGE metrics
    merge_metrics = (
        target_table.history(1)
        .select("operationMetrics")
        .first()["operationMetrics"]
    )

    print(
        f"Source records: "
        f"{merge_metrics.get('numSourceRows', 'N/A')}"
    )

    print(
        f"Inserted records: "
        f"{merge_metrics.get('numTargetRowsInserted', 'N/A')}"
    )

    print(
        f"Updated records: "
        f"{merge_metrics.get('numTargetRowsUpdated', 'N/A')}"
    )

    target_count_after = target_table.toDF().count()

    print(f"Target row count after MERGE: {target_count_after}")

    print("\nDelta MERGE completed successfully!")


def validate_loaded_batch(spark, incremental_df):

    print("\n--- Incremental Batch Validation ---")

    target_df = (
        spark.read
        .format("delta")
        .load(str(TARGET_PATH))
    )

    # 1. Validate schema consistency
    schema_match = incremental_df.schema == target_df.schema

    print(f"Schema match: {schema_match}")

    if not schema_match:
        raise ValueError(
            "Source and target schemas do not match."
        )

    # 2. Identify records belonging to the current batch
    batch_keys = incremental_df.select("movement_id").distinct()

    target_batch_df = (
        target_df.join(
            batch_keys,
            on="movement_id",
            how="inner"
        )
        .select(*incremental_df.columns)
    )

    # 3. Compare batch row counts
    source_count = incremental_df.count()
    target_count = target_batch_df.count()

    print(f"Extracted batch records: {source_count}")
    print(f"Matching target records: {target_count}")

    # 4. Validate target key uniqueness
    duplicate_ids = (
        target_df.groupBy("movement_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    null_ids = target_df.filter(
        F.col("movement_id").isNull()
    ).count()

    print(f"Duplicate target movement IDs: {duplicate_ids}")
    print(f"Null target movement IDs: {null_ids}")

    # 5. Compare full record contents
    source_only = incremental_df.exceptAll(
        target_batch_df
    ).count()

    target_only = target_batch_df.exceptAll(
        incremental_df
    ).count()

    print(f"Source batch content mismatches: {source_only}")
    print(f"Target batch content mismatches: {target_only}")

    # 6. Raise an exception if validation fails
    if (
        source_count != target_count
        or duplicate_ids != 0
        or null_ids != 0
        or source_only != 0
        or target_only != 0
    ):
        raise ValueError(
            "Incremental batch validation failed. "
            "Watermark will not be advanced."
        )

    print("\nIncremental batch validation passed!")


def advance_watermark(
    spark,
    lower_watermark,
    upper_watermark
):

    print("\n--- Watermark Advancement ---")

    # Prevent backward or unnecessary watermark updates
    if upper_watermark <= lower_watermark:
        raise ValueError(
            "New watermark must be greater than the previous watermark."
        )

    watermark_table = DeltaTable.forPath(
        spark,
        str(WATERMARK_PATH)
    )

    # Capture the successful processing time in UTC
    successful_run = datetime.now(
        timezone.utc
    ).replace(tzinfo=None)

    print(f"Previous watermark: {lower_watermark}")
    print(f"New watermark: {upper_watermark}")

    # Update the persisted control record
    watermark_table.update(
        condition=(
            (F.col("pipeline_name") == PIPELINE_NAME)
            &
            (
                F.col("last_watermark")
                == F.lit(
                    lower_watermark.isoformat(sep=" ")
                ).cast("timestamp_ntz")
            )
        ),
        set={
            "last_watermark": F.lit(
                upper_watermark.isoformat(sep=" ")
            ).cast("timestamp_ntz"),

            "last_successful_run": F.lit(
                successful_run.isoformat(sep=" ")
            ).cast("timestamp_ntz")
        }
    )

    # Verify that the new watermark was persisted
    persisted_watermark = get_last_watermark(spark)

    if persisted_watermark != upper_watermark:
        raise ValueError(
            "Persisted watermark does not match the expected value."
        )

    print(f"Persisted watermark: {persisted_watermark}")

    print(f"Successful run timestamp (UTC): {successful_run}")

    print("\nWatermark advanced successfully!")


def main(simulate_failure=False):

    spark = create_spark_session("IncrementalInventoryLoad")

    try:

        print("\nBig Data Delicacies - Incremental Extraction")

        # 1. Retrieve the previous successful watermark
        lower_watermark = get_last_watermark(spark)

        print(f"\nLower watermark: {lower_watermark}")

        # 2. Read a consistent source snapshot
        source_df = read_source_snapshot(spark)

        # 3. Determine the upper extraction boundary
        upper_watermark = get_upper_watermark(source_df)

        print(f"Upper watermark: {upper_watermark}")

        # 4. Check whether new data is available
        if upper_watermark is None or upper_watermark <= lower_watermark:

            print("\nNo new or updated records available.")

            return

        # 5. Extract new and modified records
        incremental_df = extract_incremental_records(
            source_df,
            lower_watermark,
            upper_watermark
        )

        extracted_count = incremental_df.count()

        print(f"\nExtracted records: {extracted_count}")

        # 6. Display extracted record counts by business date
        print("\nExtracted records by movement date:")

        (
            incremental_df.groupBy("movement_date")
            .count()
            .orderBy("movement_date")
            .show()
        )

        # 7. Display extracted timestamp range
        print("\nExtracted timestamp range:")

        incremental_df.agg(
            F.min("updated_at").alias("min_updated_at"),
            F.max("updated_at").alias("max_updated_at")
        ).show(truncate=False)

        print("\nIncremental extraction completed successfully!")

        # 8. MERGE extracted records into target
        merge_into_target(spark, incremental_df)

        # 9. Validate successfully merged records
        validate_loaded_batch(spark, incremental_df)

        # Simulate a failure before watermark advancement
        if simulate_failure:

            print("\n--- Simulated Pipeline Failure ---")

            print("Target MERGE and validation completed.")

            print("Watermark advancement has not been executed.")

            print(
                f"Current persisted watermark: "
                f"{get_last_watermark(spark)}"
            )

            raise RuntimeError(
                "Simulated failure before watermark advancement."
            )

        # 10. Advance watermark only after successful processing
        advance_watermark(
            spark,
            lower_watermark,
            upper_watermark
        )

        print("\nIncremental load completed successfully!")

    finally:

        spark.stop()


if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Incremental inventory loading pipeline"
    )

    parser.add_argument(
        "--simulate-failure",
        action="store_true",
        help="Simulate a failure before watermark advancement"
    )

    args = parser.parse_args()

    main(simulate_failure=args.simulate_failure)
