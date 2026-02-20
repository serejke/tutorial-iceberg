# What problem does Iceberg's time travel solve?

**Question:** With raw Parquet files, every write just adds more files to a directory. What challenges does this create for historical queries, recovery, and consistency, and how does Iceberg's snapshot-based time travel solve them?

---

## The raw Parquet scenario

With a directory of Parquet files, your table is just "whatever files are in the folder right now." There's no history.

### 1. You can't go back

Say your pipeline ingests 4 batches of trade data over a day. After batch 3, someone reports numbers look wrong. You want to check: "what did the table look like after batch 2?" With raw Parquet, you can't. The files are all mixed together in one directory. You'd need to have manually organized files by batch (naming conventions, subdirectories) and then build custom logic to read only the right subset. Most people don't do this.

### 2. Recovering from bad writes is destructive

Imagine batch 4 has corrupted data — a bug in the producer wrote garbage. With raw Parquet, your options are:

- Figure out which specific files came from batch 4 and delete them (hope you tagged them somehow)
- Restore from a backup (if you have one)
- Reprocess everything from scratch

All of these are manual, error-prone, and risky. If you delete the wrong files, that data is gone.

### 3. No consistent reads during writes

If a query starts reading the directory while a new batch is being written (files appearing one by one), it might see a partial batch — some new files but not others. There's no atomicity. You get inconsistent results depending on timing.

### 4. Auditing and debugging are guesswork

"What exactly changed in yesterday's load?" With raw Parquet, you have no record. You'd need external logging, file timestamps, or a homegrown tracking system.

---

## What Iceberg does differently

Every write operation (append, overwrite, delete) creates a **snapshot** — an immutable pointer to the exact set of data files that made up the table at that moment.

**Snapshots are just metadata pointers, not data copies.** This is the critical insight. When you append batch 2, Iceberg doesn't copy batch 1's files. The snapshot for "after batch 2" simply records: "this table consists of files A, B (from batch 1) and C, D (from batch 2)." The snapshot for "after batch 1" still says: "this table consists of files A, B." Same physical files, different metadata views.

**Going back is a single SQL clause.** As the demo shows (`demos/time_travel.py`, Step 4):

```sql
SELECT COUNT(*) FROM trades VERSION AS OF {snapshot_id}
```

That's it. You're reading the table exactly as it was after any previous write. No file surgery, no backups, no guesswork.

**Recovery from bad writes is instant.** If batch 4 was bad, you roll back to the snapshot after batch 3. Iceberg just points the "current" pointer back to the old snapshot. The bad data files can be garbage-collected later. Zero risk of deleting the wrong thing.

**Reads are always consistent.** A query is pinned to a specific snapshot. Even if a new batch is being written concurrently, the reader sees a complete, consistent view — it never reads a partial write.

**Full audit trail is built in.** The `snapshots` metadata table records every operation: when it happened, what type (append/overwrite/delete), how many records were added, what the total became. This is free — no external logging needed.

---

## Summary

With raw Parquet, your table has no memory — it's just "the current pile of files." With Iceberg, every state of the table is preserved and queryable. The cost of this is essentially zero because snapshots share the underlying data files. You get undo, audit, consistent reads, and point-in-time queries for free.
