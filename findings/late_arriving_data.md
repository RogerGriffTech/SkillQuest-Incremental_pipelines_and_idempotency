# Late-Arriving and Updated Inventory Records

## Objective
Demonstrate that Big Data Delicacies' existing PySpark and Delta Lake incremental pipeline handles historical corrections and late-arriving records without duplication or data loss. This addresses the 7 XP late/updated data criterion and demonstrates the matched-update branch of MERGE.

## Starting state
Source and target each contained 800 records. Source Delta version was 1 and the saved watermark was `2026-12-08 23:57:30` (UTC convention).

## Source changes
`generate_source_changes.py` applied one insert and one update to the source. Source count increased from 800 to 801, with zero duplicate IDs.

| Field | Corrected delivery | Late delivery |
|---|---|---|
| Movement ID | MOV000001 | MOV000801 |
| Ingredient | Salmon | Tomatoes |
| Quantity | 27.00 → 30.00 KG | 25.00 KG |
| Business date | 2026-12-01 | 2026-12-05 |
| Created at | 2026-12-01 13:14:08 (unchanged) | 2026-12-09 10:00:00 |
| Updated at | 2026-12-09 09:00:00 | 2026-12-09 10:00:00 |

![Historical correction](images/historical_record_correction.png)

The correction preserves the business key and creation timestamp. The late delivery retains its historical business date despite being entered four calendar days later.

## Incremental extraction
The pipeline reads a pinned source snapshot (version 2) and selects `updated_at > lower_watermark AND updated_at <= upper_watermark`. Both changes qualify even though their business dates precede the saved watermark. Filtering by business date instead would miss both changes.

![Watermark eligibility](images/late_arrival_timeline.png)

## MERGE and validation evidence
The existing MERGE matches on `movement_id`, updates matched records only when the source timestamp is newer, and inserts unmatched records. No pipeline code changes were required.

```text
Lower watermark: 2026-12-08 23:57:30
Source Delta version: 2
Upper watermark: 2026-12-09 10:00:00
Extracted records: 2
Target row count before MERGE: 800
Inserted records: 1
Updated records: 1
Target row count after MERGE: 801
Incremental batch validation passed!
Persisted watermark: 2026-12-09 10:00:00
Successful run timestamp (UTC): 2026-12-18 17:08:14.506719
Incremental load completed successfully!
```

The batch validation confirmed schema equality, two matching target records, zero duplicate or null IDs and zero content mismatches in both directions. Watermark advancement occurred after successful MERGE and validation.

## Idempotent rerun
The successful retry returned:

```text
Lower watermark: 2026-12-09 10:00:00
Source Delta version: 2
Upper watermark: 2026-12-09 10:00:00
No new or updated records available.
```

![MERGE results](images/late_arrival_merge_results.png)

The rerun skipped MERGE; zero insert/update operations are inferred from that early exit, not reported MERGE metrics.

![Record progression](images/late_arrival_target_progression.png)

## Independent reconciliation
| Check | Observed result |
|---|---|
| Source / target counts | 801 / 801 |
| Schema match | True |
| Unique movement IDs | 801 |
| Duplicate / null IDs | 0 / 0 |
| Missing / unexpected target records | 0 / 0 |
| Source-only / target-only exact rows | 0 / 0 |

![Daily distribution](images/late_arrival_daily_distribution.png)

December 5 increased to 101 records; all other dates December 1–8 retained 100 each. The correction did not increase December 1's count.

![Final reconciliation](images/late_arrival_reconciliation.png)

The independent validation printed `All target data validations passed!`. Full bidirectional row comparison confirms both changed records match the source exactly.

## Reproduction
Run in order from the repository root, starting from the established 800-record baseline:

```powershell
python -m src.generate_source_changes
python -u -m src.incremental_load
python -u -m src.incremental_load
python -m validations.validate_target
```

Code: [Source changes](../src/generate_source_changes.py), [Incremental load](../src/incremental_load.py), [Target validation](../validations/validate_target.py).

## Limitations and runtime observations
- The simulation uses fixed IDs and timestamps. The source must reliably assign timestamps strictly newer than the saved watermark for newly visible changes. Backdated or equal-boundary changes can be missed; hard deletes are outside scope.
- The original baseline source validation assumes creation and business dates coincide; this is not a valid assumption after late arrivals.
- An initial no-change rerun encountered an intermittent Spark BlockManager registration NullPointerException before the application heading. A fresh terminal retry succeeded; the root cause remains unresolved. No data reset was needed.
- Missing-statistics, local checkpoint and Windows Snappy cleanup warnings were observed in the runs but did not prevent the recorded successful results.

## Conclusion
The pipeline processed one historical update and one late insert using its existing watermark and MERGE logic. The final rerun performed no additional work and independent reconciliation confirmed 801 matching records with no duplicates or mismatches.
