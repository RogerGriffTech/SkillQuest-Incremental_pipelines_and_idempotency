from datetime import datetime
from pathlib import Path

from delta.tables import DeltaTable

from src.common import create_spark_session


DATA_DIR = Path(__file__).resolve().parent.parent / "data"

WATERMARK_PATH = DATA_DIR / "control" / "pipeline_watermarks"

PIPELINE_NAME = "inventory_movements"

INITIAL_WATERMARK = datetime(1900, 1, 1)


WATERMARK_SCHEMA = """
    pipeline_name STRING,
    last_watermark TIMESTAMP_NTZ,
    last_successful_run TIMESTAMP_NTZ
"""


def main():

    spark = create_spark_session("InitializeWatermark")

    try:

        print("\nBig Data Delicacies - Watermark Initialization")

        # Prevent accidental reset of an existing watermark
        if DeltaTable.isDeltaTable(spark, str(WATERMARK_PATH)):

            print("\nWatermark control table already exists.")
            print("Existing watermark will be preserved.")

        else:

            records = [
                (
                    PIPELINE_NAME,
                    INITIAL_WATERMARK,
                    None
                )
            ]

            df = spark.createDataFrame(
                records,
                schema=WATERMARK_SCHEMA
            )

            df.write \
                .format("delta") \
                .mode("errorifexists") \
                .save(str(WATERMARK_PATH))

            print("\nWatermark control table created successfully.")

        # Verify persisted control table
        print("\nCurrent watermark control table:")

        watermark_df = spark.read \
            .format("delta") \
            .load(str(WATERMARK_PATH))

        watermark_df.show(truncate=False)

        assert watermark_df.count() == 1

        print("\nWatermark initialization completed successfully!")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()