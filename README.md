# Data Engineering Deep Dives
Notes on data engineering with **Databricks**: core concepts, performance tuning and production incidents, each explained through a real use case with simple diagrams.

**Note:** These notes are a work in progress. New chapters are added regularly.

## Part 1: Concepts
_Architecture breakdowns, frameworks and proof-of-concept notes._
 * [Chapter 1 - Delta Lake and the Small Files Problem](./01.%20Delta%20Lake%20and%20Small%20Files/)
 * [Chapter 2 - Medallion Architecture](./02.%20Medallion%20Architecture/)

## Part 2: Performance Tuning
_Query optimization, shuffle/skew fixes, memory tuning and benchmarks._
 * Coming soon

## Part 3: Production Incidents
_Sanitized root-cause analyses, edge cases and failure recoveries._
 * Coming soon

## How each chapter is structured
1. **Introduction**: what the chapter covers
2. **Understanding the problem**: the use case and what goes wrong
3. **How it works**: the concept, with diagrams
4. **Deep dive / fix**: the solution, with small code snippets
5. **Wrap up**: a symptom → cause → fix table

# Additional Resources

### Delta Lake
- [Delta Lake documentation](https://docs.delta.io/)
- [Delta Lake: High-Performance ACID Table Storage (VLDB paper)](https://www.vldb.org/pvldb/vol13/p3411-armbrust.pdf)
- [Databricks: Optimize data file layout](https://docs.databricks.com/aws/en/delta/optimize)

### Medallion Architecture
- [Databricks: Medallion lakehouse architecture](https://docs.databricks.com/aws/en/lakehouse/medallion)
- [Databricks: Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/)

### Spark
- [Spark SQL performance tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html)
