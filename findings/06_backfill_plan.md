# Three-Day Backfill Plan

## Big Data Delicacies — Inventory Movements

### Objective and scope

Recover missing or incorrect historical inventory movements without introducing duplicates, losing records or disrupting the production watermark. This is a proposed recovery plan, not an executed test. The validated baseline is 801 source and target records, zero duplicates and zero content mismatches, source Delta version 2, and watermark `2026-12-09 10:00:00` (UTC).

| Affected business date | Expected records at version 2 |
|---|---:|
| December 3, 2026 | 100 |
| December 4, 2026 | 100 |
| December 5, 2026 | 101 |
| Total | 301 |

The December 5 count includes the late tomato delivery. The other 500 records are outside the proposed recovery scope.

![Backfill scope](images/backfill_scope.png)

### Recovery procedure

1. Pause scheduled incremental loads and confirm no other target writer is active. Record the target version and production watermark for recovery and auditing.
2. Pin an authoritative source snapshot and record its version. Confirm that the source contains the complete affected history; if not, recover it from a trusted upstream archive first.
3. Extract by business date, independently of the production watermark:

```sql
SELECT * FROM source_inventory_movements
WHERE movement_date BETWEEN '2026-12-03' AND '2026-12-05';
```

The SQL is illustrative; the local implementation would filter the pinned Delta DataFrame by `movement_date`.

4. Validate schema, non-null keys and timestamps, unique movement IDs, and expected source counts. Check that affected keys have not moved outside the date range; investigate such cases before applying changes.
5. MERGE on `movement_id` using the repair rules below. Do not truncate the target or blindly append records.
6. Reconcile affected keys and complete row contents against the pinned source; compare unaffected target rows against the pre-backfill target snapshot. Investigate unexpected rows and newer target versions rather than deleting or overwriting them automatically.
7. Verify the production watermark remains unchanged. Rerun the same pinned recovery batch to confirm no further changes are needed. Resume scheduled processing only after reconciliation succeeds. If validation fails, keep the job paused, investigate and retry safely; use the recorded target version for controlled rollback if necessary.

![Recovery workflow](images/backfill_architecture.png)

### MERGE repair rules

| Condition | Action |
|---|---|
| Target key missing | Insert |
| Source timestamp newer | Update |
| Equal timestamp, different contents | Repair from authoritative source using null-safe comparisons |
| Equal timestamp, identical contents | Skip |
| Target timestamp newer | Preserve and investigate |

![MERGE decisions](images/backfill_merge_decisions.png)

The existing incremental MERGE updates only when `source.updated_at > target.updated_at`. A dedicated repair operation must additionally permit equal-timestamp content corrections. For example, a corrupted MOV000801 quantity of 20 kg with the same timestamp as the authoritative 25 kg source would otherwise be skipped. Hard-delete synchronization is outside this project's scope.

### Success criteria

At the current baseline, expected recovery results are 301 correct affected records, 500 unchanged unaffected records, 801 total target records, zero duplicate keys, zero unresolved content mismatches and an unchanged production watermark. These are proposed acceptance criteria, not measured backfill results. Recalculate counts if the source snapshot changes. Do not advance the global watermark from a date-limited backfill, because changes outside that date range may still require normal ingestion.

### Related implementation

- [Incremental pipeline](../src/incremental_load.py)
- [Target reconciliation](../validations/validate_target.py)
- [Late-arriving data findings](late_arriving_data.md)
