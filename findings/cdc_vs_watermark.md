# CDC vs. Watermark-Based Extraction

## Big Data Delicacies — Inventory Movements

### Watermark extraction (implemented)

The pipeline pins a source Delta snapshot, reads the persisted lower watermark, calculates the upper boundary using MAX(updated_at), and extracts rows where `lower < updated_at <= upper`. It merges by movement_id, validates the loaded batch and persists the upper watermark only after success. Safe replay was demonstrated after a simulated failure between MERGE and watermark advancement.

![Watermark architecture](images/watermark_architecture_comparison.png)

Advantages include simple scheduled ingestion, no transaction-log access, and straightforward state management. Limitations include reliance on reliable update timestamps, missed intermediate changes, and no inherent hard-delete detection. Changes committed with timestamps at or below the saved watermark can be missed. The current design assumes a single writer and strictly newer timestamps for newly committed changes.

### Log-based CDC (proposed alternative)

CDC is a broad category of change detection; this comparison focuses on transaction-log-based CDC and supported change feeds. A connector reads committed inserts, updates and deletes, tracks source positions, and applies ordered, deduplicated changes to the destination. Persist progress only after successful application. CDC does not itself guarantee exactly-once delivery or target writes.

![CDC architecture](images/cdc_architecture.png)

CDC can support lower latency, intermediate change history and delete propagation without relying on application update timestamps. It introduces connector operations, permissions, ordering, schema evolution, monitoring and retention requirements. If required log history expires, a new snapshot or other recovery process may be necessary.

### Hypothetical example

A salmon delivery changes from 27 kg at 08:00 to 32 kg at 09:00, 36 kg at 10:00 and 30 kg at 11:00. A noon watermark extraction returns the latest 30 kg record; CDC can capture four events if capture began before the first event and the source exposes all changes. Both can produce the same current target state, but only the retained event history preserves intermediate changes. This example is illustrative, not a measured execution.

![Change history](images/cdc_change_history.png)

| Feature | Watermark extraction | Log-based CDC |
|---|---|---|
| Detection | Update timestamp | Log or change feed |
| Inserts and updates | Latest row state | Individual events |
| Hard deletes | Not inherent | Supported with delete application |
| Intermediate changes | May be missed | Can be retained |
| Latency | Typically scheduled batch | Near-real-time possible |
| Progress | Timestamp watermark | Offset or commit version |
| Complexity | Usually lower | Usually higher |
| Recovery | Replay bounded range | Resume retained source position |
| Retention | Source history availability | Log/change-feed availability |
| Idempotency | Safe MERGE | Safe event application and checkpointing |
| Backfill | Historical business-date extraction | Snapshot or retained change history |

### Technology selection

![Technology selection](images/cdc_technology_selection.png)

Watermark extraction meets the current requirements for daily inventory reporting, historical corrections and late-arriving records. CDC is a stronger candidate for real-time inventory monitoring, delete synchronization and detailed change-event auditing.

### Future Delta Change Data Feed option

Delta CDF could expose `_change_type`, `_commit_version` and `_commit_timestamp`. A future pipeline could track the last successfully applied commit version instead of updated_at. CDF must be enabled before the changes to be captured, and history is subject to retention. Updates may expose preimages and postimages; the consumer must apply the appropriate event types in order. CDF is not enabled or implemented as part of this assignment.

### Related implementation

- [Incremental pipeline](../src/incremental_load.py)
- [Watermark implementation](watermark_implementation.md)
- [Backfill plan](backfill_plan.md)
