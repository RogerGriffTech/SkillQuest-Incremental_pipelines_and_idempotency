# Incremental Loading and Idempotency

## Learning Objective

Build an incremental load that can be rerun or backfilled
safely without duplicating or losing data.

## Expected Findings

1. A watermark-based extract of changed rows from a source table.

2. A MERGE (upsert) into the target, in Delta Lake or a warehouse.

3. Proof that running the same day twice gives identical
   results (row counts before and after).

4. A late-arriving or updated record handled correctly.

5. A short backfill plan for 3 bad days, and a comparison
   of change data capture with watermark extraction.

6. Code, run evidence and a one-page design note.

## Grading Rubric — Up to 35 XP

| Grading Criteria | Maximum XP |
|---|---:|
| Correct watermark logic, saved only after success | 8 |
| MERGE and idempotent rerun proven | 10 |
| Late or updated data handled | 7 |
| Backfill plan and CDC comparison | 10 |
| **Total** | **35** |