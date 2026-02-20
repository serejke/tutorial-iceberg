# What problem does Iceberg solve for schema evolution?

**Question:** When working with raw Parquet files, you can simply start writing new files with additional columns at any point. What challenges does this create, and how does Iceberg's approach to schema evolution solve them?

---

## The raw Parquet scenario

Say you have a directory `trades/` full of Parquet files with 8 columns. One day you start writing new files that include `priceUsd`. Now you have:

- **Old files:** 8 columns (no `priceUsd`)
- **New files:** 9 columns (with `priceUsd`)

Here's what goes wrong:

### 1. Reading mixed-schema files is fragile

If you do `spark.read.parquet("trades/")`, Spark by default picks the schema from **whichever file it reads first**. If it grabs an old file, the `priceUsd` column is silently missing from ALL rows — even the new ones that actually have it. Your data is there but invisible.

You can turn on `mergeSchema=true`, but then Spark has to **scan every file's footer** to build a union schema. On a table with thousands of files, this is slow and gets worse over time.

### 2. There's no source of truth for "the schema"

With raw Parquet, the schema lives inside each individual file. There's no single place that says "this table has these 9 columns." Every reader, every tool, every teammate has to figure it out independently. Different tools may infer different schemas depending on which files they sample.

### 3. Column renaming requires rewriting every file

In the demo (`demos/schema_evolution.py`, Step 6):

```python
spark.sql(f"ALTER TABLE {TABLE} RENAME COLUMN inAmount TO inputAmount")
```

With raw Parquet? Renaming `inAmount` → `inputAmount` means you must **rewrite every single Parquet file** to change the column name in the file metadata. If you have 10 TB of data, that's a 10 TB rewrite operation — hours of compute, risk of corruption if it fails midway, and no atomic rollback if something goes wrong.

### 4. No enforcement or safety

Nothing stops a producer from accidentally writing a file with `inAmount` as a `STRING` instead of `BIGINT` into the same directory. You find out when a query blows up in production.

---

## What Iceberg does differently

The key insight:

> **Iceberg decouples schema from physical storage.**

Concretely:

**Columns are tracked by integer ID, not by name.** When the table is created, `inAmount` gets assigned ID `6`. Every data file records that column 6 contains the inAmount values. When you rename it to `inputAmount`, Iceberg updates a single metadata entry: "ID 6 is now called `inputAmount`." The data files are never touched. This is why the demo says "no data files were rewritten" — it's literally a one-line JSON change in the metadata.

**The schema lives in metadata, not in files.** When you `ADD COLUMN priceUsd`, Iceberg records: "column ID 9, type=double, added in snapshot X." Any file that doesn't contain column 9 automatically returns `null` for it at read time. No merge-schema scan. No sampling. No ambiguity.

**Reads are always consistent.** A query hits the metadata first, gets the authoritative schema, and then knows exactly how to read every data file — old and new — correctly. An old file missing `priceUsd`? Return null. A file with the old name `inAmount`? Map ID 6 to the current name `inputAmount`. No surprises.

---

## Summary

The "unlock" isn't that schema evolution is impossible without Iceberg — you _can_ hack around it with `mergeSchema`, file rewrites, and naming conventions. The unlock is that with Iceberg, schema changes are **instant metadata operations regardless of table size**. Adding a column to a 100 TB table takes the same milliseconds as a 100 MB table. Renaming a column is free. And every reader always sees a consistent, correct schema without needing to scan files or guess.

With raw Parquet, the cost and risk of schema changes **scales with data size**. With Iceberg, it doesn't.
