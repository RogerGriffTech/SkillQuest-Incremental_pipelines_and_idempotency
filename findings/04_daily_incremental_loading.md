# Daily Incremental Loading and Failure Recovery

## Objective

Demonstrate that a daily inventory batch can be replayed safely after a failure between target commit and watermark advancement.

## Daily source preparation

The historical source and target contained 700 records across December 1–7, 2026. The daily generator used December 8, seed 43 and movement IDs MOV000701–MOV000800. It inserted 100 new source records using an insert-only MERGE. Source count increased to 800, with zero duplicate IDs. Daily timestamps ranged from `2026-12-08 06:17:57` to `2026-12-08 23:57:30`.

![Record progression](images/daily_record_progression.png)

## Failure simulation and recovery

The failure flag deliberately raises a RuntimeError after the target MERGE and batch validation but before watermark advancement. The target commit remains durable. An independent control-table check confirmed the old watermark and successful-run timestamp; full target validation confirmed all 800 records matched the source. The normal recovery run extracted the same batch and performed no inserts or updates because matching records already had the same timestamp.

![Failure recovery lifecycle](images/failure_recovery_lifecycle.png)

| Metric | Simulated failure | Recovery | Final rerun |
|---|---:|---:|---:|
| Source version | 1 | 1 | 1 |
| Eligible records | 100 | 100 | 0 |
| Target before | 700 | 800 | 800 |
| Inserted | 100 | 0 | 0 (skipped) |
| Updated | 0 | 0 | 0 (skipped) |
| Target after | 800 | 800 | 800 |
| Batch validation | Passed | Passed | Skipped |
| Persisted watermark | Dec 7 23:43:55 | Dec 8 23:57:30 | Dec 8 23:57:30 |
| Outcome | Intentional failure | Success | No changes |

![Execution comparison](images/daily_execution_comparison.png)

The final rerun exited before extraction and MERGE; its zero eligible records are inferred from the equal boundaries, not a separate extraction count.

## Run evidence

Failure:

```text
RuntimeError: Simulated failure before watermark advancement.
```

Recovery:

```text
Lower watermark: 2026-12-07 23:43:55
Source Delta version: 1
Upper watermark: 2026-12-08 23:57:30
Extracted records: 100
Target row count before MERGE: 800
Source records: 100
Inserted records: 0
Updated records: 0
Target row count after MERGE: 800
Incremental batch validation passed!
Persisted watermark: 2026-12-08 23:57:30
Successful run timestamp (UTC): 2026-12-18 16:50:47.558001
Watermark advanced successfully!
Incremental load completed successfully!
```

Final rerun:

```text
Lower watermark: 2026-12-08 23:57:30
Source Delta version: 1
Upper watermark: 2026-12-08 23:57:30
No new or updated records available.
```

## Independent final reconciliation

| Validation | Observed result |
|---|---:|
| Source records | 800 |
| Target records | 800 |
| Schema match | True |
| Unique movement IDs | 800 |
| Duplicate IDs | 0 |
| Null IDs | 0 |
| Missing target records | 0 |
| Unexpected target records | 0 |
| Source rows not matched exactly | 0 |
| Target rows not matched exactly | 0 |

Every business date from December 1 through December 8 contained 100 target records. Full bidirectional comparison passed after both the simulated failure and final rerun.

![Final reconciliation](images/final_reconciliation.png)

## Reproduction sequence

Starting with the validated 700-record historical load and December 7 watermark, execute the following commands in order. The failure command is expected to raise an exception; continue with independent checks afterward.

```powershell
python -m src.generate_daily_source
python -u -m src.incremental_load --simulate-failure
python -m src.initialize_watermark
python -m validations.validate_target
python -u -m src.incremental_load
python -u -m src.incremental_load
python -m validations.validate_target
```

- [Daily source generator](../src/generate_daily_source.py)
- [Incremental pipeline](../src/incremental_load.py)
- [Full target validation](../validations/validate_target.py)
- [Spark configuration](../src/common.py)

## Runtime observations

Repeated Spark BlockManager initialization failures prevented earlier attempts from reaching pipeline logic. Changing to `local[2]` allowed the subsequent failure simulation and recovery tests to complete; the root cause remains unconfirmed. Windows Snappy cleanup errors occurred after successful data operations. The watermark update's missing-statistics warning did not prevent successful read-back verification.

## Conclusion

The same daily batch was processed twice, with target counts of 800 before and after recovery and zero additional inserts or updates. Independent reconciliation confirms no missing, duplicate or mismatched records. The final rerun avoided unnecessary processing. These results demonstrate safe retry for the tested failure point and daily idempotency. Actual updates, late-arriving records and the three-day backfill plan remain separate assignment requirements.
