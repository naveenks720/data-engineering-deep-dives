# Chapter 1: Medallion Architecture

## Introduction
The **medallion architecture** is the most common way to organize data in a lakehouse. Data moves through three layers, **Bronze → Silver → Gold**, and gets cleaner and more useful at each step.

This chapter covers:
- What goes wrong when one pipeline does everything.
- What each layer is for, and what it should *not* contain.
- A small end-to-end example on Databricks.
- Common design mistakes.

## Step 1: Understanding the Problem
### Use case
A retail company has **50 stores** and an online shop. Sales data arrives from three places:
- **POS systems**: CSV files from each store, every hour.
- **Website**: JSON order events.
- **CRM**: a daily export of customers.

Leadership wants a **daily sales dashboard**. The first version is a single notebook:

<div style="margin-left:2rem">
  <img src="./images/naive-pipeline.svg" alt="One big notebook doing everything" width="600">
</div>

### What goes wrong
- **Raw data is lost.** The notebook overwrites its output. When a bug is found in the cleaning logic, there is nothing to reprocess from.
- **One bad file breaks everything.** A store sends a CSV with a new column, and the whole dashboard is empty that morning.
- **Logic is duplicated.** The data science team needs clean orders too, so they copy the cleaning code. Six months later the two versions disagree on revenue.
- **Hard to debug.** When a number looks wrong, nobody can tell if the problem is in the source, the cleaning or the aggregation.

### Requirements
- Keep the raw data so any step can be **re-run**.
- Clean data **once** and let many teams reuse it.
- Make it obvious **where** a problem happened.

## Step 2: How It Works
<div style="margin-left:2rem">
  <img src="./images/medallion-layers.svg" alt="Bronze, Silver and Gold layers" width="650">
</div>

| Layer | Contains | Typical operations | Who uses it |
|---|---|---|---|
| 🥉 **Bronze** | Raw data, exactly as received, plus metadata (`_ingested_at`, `_source_file`) | Append only. No filtering, no business logic | Data engineers |
| 🥈 **Silver** | Cleaned, typed, deduplicated data. One row = one real thing (an order, a customer) | Cast types, fix nulls, dedupe, `MERGE`, join reference data | Analysts, data scientists |
| 🥇 **Gold** | Aggregated, business-ready tables, built for a specific use case | `GROUP BY`, KPIs, star-schema facts and dimensions | Dashboards, reports, apps |

> 🍳 **Analogy:** a restaurant kitchen. **Bronze** is the delivery room: ingredients exactly as they arrived. **Silver** is prep: washed, chopped, portioned. **Gold** is the plated dish for a specific order. If a dish goes wrong, you go back to prep, not to the farm.

A simple way to lay it out in Unity Catalog is one schema per layer:
```
retail (catalog)
├── bronze.orders_raw
├── silver.orders
└── gold.daily_sales
```

## Step 3: Building It
### Bronze: land raw data, never lose it
```python
from pyspark.sql import functions as F

(spark.readStream.format("cloudFiles")                     # Auto Loader
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "/Volumes/retail/bronze/meta/orders_schema")
    .load("/Volumes/retail/landing/orders/")
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .writeStream
    .option("checkpointLocation", "/Volumes/retail/bronze/meta/orders_checkpoint")
    .trigger(availableNow=True)                            # process new files, then stop
    .toTable("retail.bronze.orders_raw"))
```
Auto Loader only picks up **new** files, and unexpected columns are kept (in `_rescued_data`) instead of failing the pipeline.

### Silver: clean once, reuse everywhere
```sql
MERGE INTO retail.silver.orders AS t
USING (
  SELECT order_id,
         store_id,
         customer_id,
         CAST(amount AS DECIMAL(10,2)) AS amount,
         to_timestamp(order_ts)        AS order_ts
  FROM retail.bronze.orders_raw
  WHERE order_id IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY _ingested_at DESC) = 1
) AS s
ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```
`MERGE` makes the step **idempotent**: running it twice gives the same result, with no duplicate orders.

> For brevity this reads all of Bronze. In production, read only new Bronze rows (streaming or Change Data Feed), covered in a later chapter.

### Gold: shape data for one use case
```sql
CREATE OR REPLACE TABLE retail.gold.daily_sales AS
SELECT DATE(order_ts) AS order_date,
       store_id,
       SUM(amount)    AS revenue,
       COUNT(*)       AS orders
FROM retail.silver.orders
GROUP BY ALL;
```
The dashboard reads only this small table, so it is fast and every chart uses the same revenue definition.

### Handling bad records
Don't silently drop bad rows. Send them to a **quarantine** table so someone can see and fix them:
```sql
INSERT INTO retail.silver.orders_quarantine
SELECT *, 'missing order_id' AS reason
FROM retail.bronze.orders_raw
WHERE order_id IS NULL;
```
With **Lakeflow Declarative Pipelines**, the same rules can be written as *expectations* (`@dp.expect_or_drop(...)`) and are tracked automatically.

## Step 4: Common Design Mistakes
| Mistake | Why it hurts | Better |
|---|---|---|
| Cleaning or filtering in Bronze | Raw data is lost; you can't reprocess after a bug | Bronze = raw + metadata only |
| Gold built directly from Bronze | Cleaning logic gets copied into every Gold table | Gold always reads from Silver |
| One huge Gold table for everyone | Slow, and every team argues over its definition | One Gold table per use case |
| Full overwrite of Silver every run | Slow and expensive as data grows | Incremental `MERGE` / streaming |
| Adding more layers ("silver_v2", "platinum") | Harder to understand and debug | Three layers is a guideline; only add one with a clear purpose |
| Dropping bad rows silently | Numbers are wrong and nobody knows why | Quarantine table + alerts |

### When you might not need it
For a small, single-source dataset that only feeds one report, three layers can be overkill. Start with Bronze + Gold and add Silver once a second consumer appears.

## Wrap Up
| Question | Answer |
|---|---|
| Where do I debug a wrong number? | Gold → Silver → Bronze, one layer at a time |
| A cleaning rule had a bug. Now what? | Fix it and rebuild Silver from Bronze |
| A new team needs clean orders | Point them at Silver, don't copy the code |
| A new dashboard is needed | Build a new Gold table from Silver |

**Key idea:** Bronze keeps the truth you *received*, Silver holds the truth you *trust*, and Gold shows the truth you *report*.

## Further Reading
- [What is the medallion lakehouse architecture?](https://docs.databricks.com/aws/en/lakehouse/medallion)
- [What is Auto Loader?](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/)
- [MERGE INTO](https://docs.databricks.com/aws/en/sql/language-manual/delta-merge-into)
- [Lakeflow Declarative Pipelines expectations](https://docs.databricks.com/aws/en/dlt/expectations)
