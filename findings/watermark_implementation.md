# Watermark Implementation

## Objective

Implement a bounded incremental extract for Big Data Delicacies inventory movements and persist progress only after successful target processing.

## Control table and extraction design

The Delta control table at `data/control/pipeline_watermarks` contains one row for `inventory_movements`. Its fields are `pipeline_name` (STRING), `last_watermark` (TIMESTAMP_NTZ), and `last_successful_run` (TIMESTAMP_NTZ). Timestamps are interpreted as UTC. Initialization uses `1900-01-01 00:00:00` and a null successful-run timestamp. Reinitialization preserves existing state, as demonstrated by two initialization runs.

![Watermark architecture](images/watermark_architecture.png)

The pipeline reads the saved lower boundary, pins the source Delta version, and calculates the maximum `updated_at` from that snapshot. It extracts records using:

```sql
updated_at > lower_watermark AND updated_at <= upper_watermark
```

The exclusive lower boundary avoids reprocessing previously acknowledged changes. The inclusive upper boundary includes all eligible records in the pinned snapshot. When the upper boundary is absent or no greater than the lower boundary, the pipeline exits without MERGE or watermark advancement.

![Extraction boundaries](images/extraction_boundaries.png)

## Persistence and validation

The target MERGE uses `movement_id` and updates matched records only when the source timestamp is newer. The pipeline validates schema, matching batch contents, uniqueness and non-null target keys before updating the control table. The update checks the previous watermark and reads back the persisted value. Target MERGE and control-table update are separate Delta transactions; a failure before watermark advancement permits safe replay rather than rolling back committed target rows.

## Observed results

| Milestone | Persisted watermark | Outcome |
|---|---|---|
| Initialization | 1900-01-01 00:00:00 | Created and preserved on rerun |
| Historical extraction | 1900-01-01 00:00:00 | 700 records extracted; advancement not yet enabled |
| Historical processing completed | 2026-12-07 23:43:55 | Advanced after validation |
| Daily simulated failure | 2026-12-07 23:43:55 | Preserved |
| Daily recovery | 2026-12-08 23:57:30 | Advanced after validation |
| Final no-change run | 2026-12-08 23:57:30 | Unchanged |

![Watermark progression](images/watermark_progression.png)

Historical source version 0 contained 700 records with timestamps from December 1, 06:02:15 through December 7, 23:43:55. The historical successful-run timestamp was `2026-12-18 16:09:32.245709` UTC. The failed daily run preserved it. Recovery recorded `2026-12-18 16:50:47.558001` UTC.

Final no-change run evidence:

```text
Lower watermark: 2026-12-08 23:57:30
Source Delta version: 1
Upper watermark: 2026-12-08 23:57:30
No new or updated records available.
```

## Troubleshooting and limitations

- Windows Python timestamp conversion raised `OSError: [Errno 22] Invalid argument` when collecting the pre-epoch initial watermark. Casting to string in Spark and parsing with `datetime.fromisoformat` resolved the observed issue.
- The Delta update emitted a missing-statistics warning. Reading back the expected persisted watermark confirmed success in the tested runs.
- Spark startup failures stopped occurring in subsequent tests after changing `local[*]` to `local[2]`; the root cause is unconfirmed. Snappy temporary JAR cleanup errors occurred after successful processing.
- This design assumes one pipeline writer and reliable, strictly newer change timestamps for newly committed changes. Backdated or equal-to-watermark changes can be missed; hard deletes are not captured. The compare-and-set condition is not a complete concurrent-writer protocol.

## Code and reproduction

- [Watermark initialization](../src/initialize_watermark.py)
- [Incremental pipeline](../src/incremental_load.py)
- [Target validation](../validations/validate_target.py)

Run from the repository root with the configured virtual environment:

```powershell
python -m src.initialize_watermark
python -u -m src.incremental_load
```

## Conclusion

The observed historical and daily runs demonstrate bounded extraction, persistence after successful validation, preservation during a simulated failure and correct no-change behavior. See [daily incremental loading](daily_incremental_loading.md) for recovery evidence.
