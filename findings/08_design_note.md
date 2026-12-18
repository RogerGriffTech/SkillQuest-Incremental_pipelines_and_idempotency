# Incremental Loading and Idempotency — Design Note

**Project:** Big Data Delicacies — Inventory Management  
**Technology:** Python, PySpark, Delta Lake  
**Processing Pattern:** Watermark-based incremental batch ingestion

## Objective

Process new and modified inventory movements, support safe reruns and historical recovery, and prevent duplicates or data loss under the defined source assumptions.

## Architecture

Three Delta tables hold operational source records, analytical target records and watermark state. Each run reads the last successful watermark, pins a source snapshot and obtains the upper boundary using `MAX(updated_at)`. Extraction uses an exclusive lower and inclusive upper boundary. MERGE matches `movement_id`, inserts new keys and updates existing rows only when the incoming timestamp is newer. The watermark advances only after MERGE and validation succeed.

![Project architecture](images/project_architecture.png)

## Reliability and Idempotency

MERGE and watermark advancement are separate transactions. A failure between them permits safe replay without duplicate inserts. Validation checks schema, key uniqueness, completeness and bidirectional full-record equality.

## Execution Results

| Scenario | Observed result |
|---|---|
| Historical load | 700 inserts |
| Historical replay | 0 inserts, 0 updates |
| Daily load | 100 additional records |
| Simulated failure | Previous watermark preserved |
| Recovery | 0 inserts, 0 updates; watermark advanced |
| Historical correction | 1 update |
| Late arrival | 1 insert |
| Final rerun | No additional changes |
| Final reconciliation | 801 matching records; zero duplicates or mismatches |

Final successful watermark: `2026-12-09 10:00:00` UTC.

## Backfill and CDC Strategy

The proposed December 3–5, 2026 backfill covers 301 source records. Use business-date filtering, a pinned snapshot, controlled MERGE repair and reconciliation without advancing the production watermark. Watermark extraction suits scheduled inventory reporting; log-based CDC is preferable for near-real-time processing, hard-delete synchronization and change-event history.

## Assumptions and Limitations

Unique movement IDs, reliable update timestamps, newly committed changes strictly above the saved watermark and a single writer are assumed. Hard deletes are out of scope. Backfill and CDC are proposed, not executed. Intermittent Spark initialization failures remain unresolved; successful retries and reconciliation confirmed data integrity. Non-blocking Windows shutdown cleanup errors were also observed.

## Conclusion

The implementation demonstrates incremental ingestion, idempotent MERGE, safe failure recovery and correct processing of late-arriving and updated records under the defined assumptions.
