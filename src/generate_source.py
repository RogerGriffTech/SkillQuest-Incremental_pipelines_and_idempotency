import random

from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
import argparse

from src.common import create_spark_session


# Configuration
RANDOM_SEED = 42
START_DATE = date(2026, 12, 1)
NUM_DAYS = 7
MOVEMENTS_PER_DAY = 100

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
SOURCE_PATH = DATA_DIR / "source" / "inventory_movements"


# Ingredient catalog
INGREDIENTS = [
    ("ING001", "Chicken Breast", "Meat", "KG"),
    ("ING002", "Ground Beef", "Meat", "KG"),
    ("ING003", "Bacon", "Meat", "KG"),
    ("ING004", "Salmon", "Seafood", "KG"),
    ("ING005", "Shrimp", "Seafood", "KG"),
    ("ING006", "Tomatoes", "Produce", "KG"),
    ("ING007", "Onions", "Produce", "KG"),
    ("ING008", "Potatoes", "Produce", "KG"),
    ("ING009", "Lettuce", "Produce", "KG"),
    ("ING010", "Bell Peppers", "Produce", "KG"),
    ("ING011", "Mozzarella", "Dairy", "KG"),
    ("ING012", "Cheddar", "Dairy", "KG"),
    ("ING013", "Milk", "Dairy", "L"),
    ("ING014", "Butter", "Dairy", "KG"),
    ("ING015", "Eggs", "Dairy and Eggs", "EA"),
    ("ING016", "Rice", "Dry Goods", "KG"),
    ("ING017", "Pasta", "Dry Goods", "KG"),
    ("ING018", "Flour", "Dry Goods", "KG"),
    ("ING019", "Olive Oil", "Oils", "L"),
    ("ING020", "Vegetable Oil", "Oils", "L")
]


SCHEMA = """
    movement_id STRING,
    ingredient_id STRING,
    ingredient_name STRING,
    category STRING,
    movement_type STRING,
    quantity DECIMAL(10,2),
    unit_of_measure STRING,
    movement_date DATE,
    created_at TIMESTAMP_NTZ,
    updated_at TIMESTAMP_NTZ
"""


def generate_records(
    start_date=START_DATE,
    num_days=NUM_DAYS,
    starting_movement_number=1,
    random_seed=RANDOM_SEED
):

    rng = random.Random(random_seed)
    records = []
    movement_number = starting_movement_number

    for day in range(num_days):
        movement_date = start_date + timedelta(days=day)

        for _ in range(MOVEMENTS_PER_DAY):

            ingredient = rng.choice(INGREDIENTS)

            ingredient_id, ingredient_name, category, unit = ingredient

            movement_type = rng.choices(
                ["DELIVERY", "CONSUMPTION", "WASTE", "ADJUSTMENT"],
                weights=[25, 60, 10, 5],
                k=1
            )[0]

            if movement_type == "DELIVERY":
                quantity = rng.randint(10, 50)

            elif movement_type == "CONSUMPTION":
                quantity = -rng.randint(1, 15)

            elif movement_type == "WASTE":
                quantity = -rng.randint(1, 5)

            else:
                quantity = rng.choice([-1, 1]) * rng.randint(1, 10)

            quantity = Decimal(quantity).quantize(Decimal("0.01"))

            created_at = datetime.combine(
                movement_date,
                datetime.min.time()
            ) + timedelta(
                hours=rng.randint(6, 23),
                minutes=rng.randint(0, 59),
                seconds=rng.randint(0, 59)
            )

            updated_at = created_at

            records.append((
                f"MOV{movement_number:06d}",
                ingredient_id,
                ingredient_name,
                category,
                movement_type,
                quantity,
                unit,
                movement_date,
                created_at,
                updated_at
            ))

            movement_number += 1

    return records


def main(simulate_failure=False):

    spark = create_spark_session("GenerateInventorySource")

    try:

        records = generate_records()

        df = spark.createDataFrame(records, schema=SCHEMA)

        print("\nBig Data Delicacies - Inventory Source Generation")

        print("\nSource schema:")
        df.printSchema()

        print("\nSample inventory movements:")
        df.show(10, truncate=False)

        print("\nWriting source Delta table...")

        df.write \
            .format("delta") \
            .mode("errorifexists") \
            .save(str(SOURCE_PATH))

        print(f"\nGenerated records: {len(records)}")
        print(f"Source location: {SOURCE_PATH}")

        print("\nSource generation completed successfully!")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()