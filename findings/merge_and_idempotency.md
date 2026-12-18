# MERGE and Idempotency — Big Data Delicacies

## Objective

Load historical inventory movements into a Delta Lake target and demonstrate that replaying the same batch preserves row counts and record contents.

## Implementation

The target initialization script creates an empty Delta table using the source schema. A second execution detected the existing table and skipped creation. The MERGE matches on `movement_id`, inserts unmatched records, and updates matched records only when `source.updated_at > target.updated_at`. Equal or older timestamps are skipped. Incoming null keys, null timestamps and duplicate keys are rejected.

Both historical runs read source Delta version 0, covering December 1–7, 2026. The extraction interval was greater than `1900-01-01 00:00:00` and less than or equal to `2026-12-07 23:43:55`. Watermark advancement was deliberately disabled to allow an identical batch replay.

## Execution results

| Metric | Initial load | Replay |
|---|---:|---:|
| Extracted records | 700 | 700 |
| Target before MERGE | 0 | 700 |
| Inserted records | 700 | 0 |
| Updated records | 0 | 0 |
| Target after MERGE | 700 | 700 |

![Historical MERGE comparison](images/merge_comparison.png)

![Target row count stability](images/target_stability.png)

![Historical batch replay workflow](images/idempotency_workflow.png)

## Data reconciliation

| Validation | Initial load | Replay |
|---|---:|---:|
| Source records | 700 | 700 |
| Target records | 700 | 700 |
| Schema match | True | True |
| Unique movement IDs | 700 | 700 |
| Duplicate movement IDs | 0 | 0 |
| Null movement IDs | 0 | 0 |
| Missing records | 0 | 0 |
| Unexpected records | 0 | 0 |
| Source rows not matched exactly | 0 | 0 |
| Target rows not matched exactly | 0 | 0 |

Both validations confirmed 100 records per business date. Left anti joins checked key completeness; `exceptAll()` in both directions checked full row values and duplicate multiplicity.

![Post-replay reconciliation](images/reconciliation_results.png)

## Run evidence

Commands executed:

```powershell
python -m src.initialize_target
python -m src.incremental_load
python -m validations.validate_target
python -m src.incremental_load
python -m validations.validate_target
```

Replay terminal results:

```text
Target row count before MERGE: 700
Source records: 700
Inserted records: 0
Updated records: 0
Target row count after MERGE: 700
Delta MERGE completed successfully!
Watermark has not been advanced yet.
Current persisted watermark: 1900-01-01 00:00:00
```

Both validation runs reported `All target data validations passed!`.

## Known issues and limitations

Spark plan truncation and Windows Snappy JAR cleanup warnings did not prevent successful processing. A Parquet writer memory warning occurred during the initial MERGE. The historical replay demonstrates batch idempotency; a dedicated daily replay, actual updated-record handling, watermark advancement and failure recovery remain pending. The design assumes unique movement IDs and strictly newer timestamps for genuine changes; deletes are out of scope.

## Conclusion

Replaying the historical batch produced zero inserts, zero updates, zero duplicates and zero content mismatches. The target retained all 700 records exactly.

## Supporting code

- [Target initialization](../src/initialize_target.py)
- [Incremental load](../src/incremental_load.py)
- [Target validation](../validations/validate_target.py)
