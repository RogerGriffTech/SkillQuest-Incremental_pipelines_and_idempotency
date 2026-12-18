# Source Data Validation — Big Data Delicacies

## Objective

Generate and validate a synthetic restaurant inventory dataset to establish a reliable baseline for incremental loading, MERGE operations and idempotency testing.

## Dataset Configuration

| Parameter | Value |
|---|---|
| Storage format | Delta Lake |
| Start date | 2026-12-01 |
| End date | 2026-12-07 |
| Historical days | 7 |
| Movements per day | 100 |
| Random seed | 42 |
| MERGE key | movement_id |
| Watermark column | updated_at |

## Validation Results

| Validation | Expected | Actual | Status |
|---|---:|---:|---|
| Total records | 700 | 700 | PASS |
| Unique movement IDs | 700 | 700 | PASS |
| Duplicate movement IDs | 0 | 0 | PASS |
| Unique ingredients | 20 | 20 | PASS |
| Historical days | 7 | 7 | PASS |
| Records per day | 100 | 100 | PASS |
| Null values | 0 | 0 | PASS |
| Invalid movement types | 0 | 0 | PASS |
| Invalid quantities | 0 | 0 | PASS |
| Timestamp mismatches | 0 | 0 | PASS |

## Movement Type Distribution

| Movement type | Record count | Actual percentage | Expected percentage |
|---|---:|---:|---:|
| CONSUMPTION | 413 | 59.00% | 60% |
| DELIVERY | 179 | 25.57% | 25% |
| WASTE | 76 | 10.86% | 10% |
| ADJUSTMENT | 32 | 4.57% | 5% |
| **Total** | **700** | **100.00%** | **100%** |

![Inventory movement distribution](images/movement_distribution.png)

Consumption is the most common movement type, accounting for 413 of the 700 records.

![Expected versus actual movement distribution](images/expected_vs_actual.png)

The observed distribution is within one percentage point of the configured generation probabilities for each movement type.

## Daily Record Distribution

![Daily inventory movement counts](images/daily_counts.png)

All seven historical dates contain exactly 100 records, confirming complete date coverage for the initial dataset.

## Timestamp Validation

| Metric | Value |
|---|---|
| Earliest created_at | 2026-12-01 06:02:15 |
| Latest created_at | 2026-12-07 23:43:55 |
| Earliest updated_at | 2026-12-01 06:02:15 |
| Latest updated_at | 2026-12-07 23:43:55 |

All initial records have matching created_at and updated_at timestamps. The maximum updated_at value of 2026-12-07 23:43:55 represents the expected watermark following the first successful historical load; it has not yet been persisted.

## Execution Evidence

Validation command:

`python -m validations.validate_source`

Terminal result:

`All source data validations passed!`

## Known Environment Issue

Spark reports temporary Snappy JAR file deletion errors during Windows shutdown. These occurred after successful source generation and validation and did not affect the observed results.

## Conclusion

The source Delta table contains 700 validated inventory movements with no duplicate movement IDs, null values, invalid quantities or timestamp inconsistencies. The dataset is ready for incremental extraction and MERGE implementation.

## Supporting Code

- [Source generation](../src/generate_source.py)
- [Source validation](../validations/validate_source.py)
