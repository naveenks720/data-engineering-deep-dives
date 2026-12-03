# Chapter 2: Delta Lake and the Small Files Problem

## Introduction
Almost every table you create in Databricks is a **Delta table**. Understanding how Delta stores data explains one of the most common reasons pipelines and dashboards get slower over time: **the small files problem**.

This chapter covers:
- How a Delta table is stored on disk.
- Why frequent small writes create thousands of tiny files.
- How to detect the problem and fix it with `OPTIMIZE`, auto-compaction and `VACUUM`.

## Step 1: Understanding the Problem
### Use case
An e-commerce company writes new **orders** into a Delta table every minute:

```python
orders_df.write.mode("append").saveAsTable("sales.orders")
```

A revenue dashboard reads this table. It is fast in the first week.

### What happens after 3 months
- The table has **~130,000 files**, most only a few KB.
- The dashboard query goes from **5 seconds → 4 minutes**.
- Adding more cluster nodes barely helps.

### Requirements for the fix
- Bring query time back to seconds.
- Keep the 1-minute ingestion (business needs fresh data).
- Stop the problem from coming back.

## Step 2: How a Delta Table Works
<div style="margin-left:2rem">
  <img src="./images/delta-table-anatomy.svg" alt="Anatomy of a Delta table" width="600">
</div>

A Delta table is two things in one folder:
- **Parquet data files**: the actual rows.
- **`_delta_log/`**: a transaction log. Each write adds one commit (JSON file) that says which data files were **added** or **removed**.

Readers first check the log to know *which* files make up the current table, then read only those files. This design gives Delta:
- **ACID writes**: a commit is all-or-nothing.
- **Time travel**: old commits still point to old files, so `VERSION AS OF` works.
- **No in-place edits**: updates and deletes write *new* files and mark old ones as removed.

> 🧾 **Analogy:** a notebook where you never erase. You only add new pages that say "ignore page 3, use page 7 instead".

## Step 3: Why Small Files Hurt
Every append creates **at least one new file**, even when it holds only a few rows.

| Ingestion | Files per day | Files after 90 days |
|---|---|---|
| Every minute, ~1 file per write | ~1,440 | **~130,000** |

Spark pays a fixed cost **per file**: listing it, opening it, reading its footer and scheduling a task. With 130,000 tiny files, the cluster spends more time on that overhead than on reading data.

### How to confirm it
```sql
DESCRIBE DETAIL sales.orders;
-- numFiles:    130000
-- sizeInBytes: 6 GB     → average ~46 KB per file 🚩
```
A healthy file size is roughly **100 MB – 1 GB**.

You can also see it in the **Spark UI**: thousands of tiny tasks that each finish in milliseconds.

## Step 4: The Fix
<div style="margin-left:2rem">
  <img src="./images/small-files-vs-optimized.svg" alt="Small files before and after OPTIMIZE" width="600">
</div>

### 1. Compact what already exists
```sql
OPTIMIZE sales.orders;
```
`OPTIMIZE` rewrites many small files into a few large ones and commits the swap to the log. Readers are never blocked.

### 2. Stop it from coming back
```sql
ALTER TABLE sales.orders SET TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',  -- write fewer, bigger files
  'delta.autoOptimize.autoCompact'   = 'true'   -- compact small files after writes
);
```
On Unity Catalog managed tables, **Predictive Optimization** can run `OPTIMIZE` automatically.

### 3. Clean up old files
`OPTIMIZE` does not delete the old small files; they are kept for time travel. Remove them once they are past the retention period:
```sql
VACUUM sales.orders;   -- default retention: 7 days
```

### Trade-offs
- `OPTIMIZE` uses compute, so schedule it (or let Predictive Optimization do it) instead of running it after every write.
- `VACUUM` removes old versions, so you cannot time-travel past the retention period.

## Wrap Up
| Symptom | Cause | Fix |
|---|---|---|
| Queries get slower every week | Too many small files | `OPTIMIZE` |
| Small files keep coming back | Frequent tiny appends | `optimizeWrite` + `autoCompact`, or Predictive Optimization |
| Storage keeps growing | Old files kept for time travel | `VACUUM` |

**Key idea:** in Delta, *how many files* matters as much as *how much data*.

## Further Reading
- [What is Delta Lake?](https://docs.databricks.com/aws/en/delta/)
- [Optimize data file layout](https://docs.databricks.com/aws/en/delta/optimize)
- [Predictive optimization](https://docs.databricks.com/aws/en/optimizations/predictive-optimization)
- [Remove unused data files with VACUUM](https://docs.databricks.com/aws/en/delta/vacuum)
