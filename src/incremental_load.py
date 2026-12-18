from pyspark.sql import functions as F

from delta.tables import DeltaTable

from src.common import create_spark_session
from src.generate_source import SOURCE_PATH
from src.initialize_watermark import WATERMARK_PATH, PIPELINE_NAME
from src.initialize_target import TARGET_PATH

from datetime import datetime


def get_last_watermark(spark):

    watermark_df = (
        spark.read
        .format("delta")
        .load(str(WATERMARK_PATH))
        .filter(F.col("pipeline_name") == PIPELINE_NAME)
    )

    records = watermark_df.select(
        F.col("last_watermark").cast("string").alias("last_watermark")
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
            > F.lit(lower_watermark.isoformat(sep=" ")).cast("timestamp_ntz")
        )
        &
        (
            F.col("updated_at")
            <= F.lit(upper_watermark.isoformat(sep=" ")).cast("timestamp_ntz")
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

    # Validate incoming MERGE keys
    invalid_keys = incremental_df.filter(
        F.col("movement_id").isNull()
        | F.col("updated_at").isNull()
    ).count()

    if invalid_keys > 0:
        raise ValueError("Incoming records contain invalid MERGE keys or timestamps.")

    duplicate_keys = (
        incremental_df.groupBy("movement_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicate_keys > 0:
        raise ValueError("Duplicate movement IDs detected in source batch.")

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

    print(f"Source records: {merge_metrics.get('numSourceRows', 'N/A')}")
    print(f"Inserted records: {merge_metrics.get('numTargetRowsInserted', 'N/A')}")
    print(f"Updated records: {merge_metrics.get('numTargetRowsUpdated', 'N/A')}")

    target_count_after = target_table.toDF().count()

    print(f"Target row count after MERGE: {target_count_after}")

    print("\nDelta MERGE completed successfully!")

def main():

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

        # The watermark must NOT be updated at this stage.
        # MERGE and target validation have not been implemented.

        print("\nWatermark has not been advanced yet.")

        print(
            f"Current persisted watermark: "
            f"{get_last_watermark(spark)}"
        )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()