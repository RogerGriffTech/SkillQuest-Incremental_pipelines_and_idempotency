from pathlib import Path

from delta.tables import DeltaTable

from src.common import create_spark_session
from src.generate_source import SCHEMA


DATA_DIR = Path(__file__).resolve().parent.parent / "data"

TARGET_PATH = DATA_DIR / "target" / "inventory_movements"


def main():

    spark = create_spark_session("InitializeInventoryTarget")

    try:

        print("\nBig Data Delicacies - Target Initialization")

        # Prevent accidental overwrite of existing target data
        if DeltaTable.isDeltaTable(spark, str(TARGET_PATH)):

            print("\nTarget Delta table already exists.")
            print("Existing target records will be preserved.")

        else:

            # Create an empty DataFrame using the source schema
            target_df = spark.createDataFrame([], schema=SCHEMA)

            target_df.write \
                .format("delta") \
                .mode("errorifexists") \
                .save(str(TARGET_PATH))

            print("\nTarget Delta table created successfully.")

        # Read the persisted target table
        target_df = (
            spark.read
            .format("delta")
            .load(str(TARGET_PATH))
        )

        print("\nTarget table schema:")

        target_df.printSchema()

        print(f"\nTarget row count: {target_df.count()}")

        print(f"Target location: {TARGET_PATH}")

        print("\nTarget initialization completed successfully!")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()