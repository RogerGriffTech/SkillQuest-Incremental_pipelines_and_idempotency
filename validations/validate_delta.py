from pathlib import Path

from src.common import create_spark_session


DATA_DIR = Path(__file__).resolve().parent.parent / "data"
DELTA_PATH = DATA_DIR / "validation" / "delta_test"


def main():
    spark = create_spark_session("DeltaLakeValidation")

    try:
        data = [
            (1, "Chicken Breast", 50),
            (2, "Tomatoes", 25),
            (3, "Olive Oil", 20)
        ]

        columns = [
            "ingredient_id",
            "ingredient_name",
            "quantity"
        ]

        df = spark.createDataFrame(data, columns)

        print("\nWriting Delta table...")

        df.write \
            .format("delta") \
            .mode("overwrite") \
            .save(str(DELTA_PATH))

        print("\nReading Delta table...")

        result_df = spark.read \
            .format("delta") \
            .load(str(DELTA_PATH))

        result_df.show()

        row_count = result_df.count()

        print(f"Expected row count: {len(data)}")
        print(f"Actual row count: {row_count}")

        assert row_count == len(data), "Row count mismatch"

        print("\nDelta Lake validation passed!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()