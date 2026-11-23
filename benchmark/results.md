# Warehouse performance evidence

Data: `core.fact_hourly_risk`, 11,505,984 hourly rows in 53 yearly partitions. Median of 5 runs after one warm-up run, measured from the client.

## 1. Partition pruning (one year of data)

| Query filter | Partitions read | Time |
|---|---|---|
| `local_year = 2024` (partition key) | 1 of 53 | 27 ms |
| same year by timestamp range (no partition key) | 53 of 53 | 322 ms |

Filtering on the partition key is **11.7× faster**: Postgres skips every other year's table instead of checking all of them.

## 2. Materialized views vs computing live

| Dashboard mart | Live (view SQL run now) | Precomputed view | Speed-up |
|---|---|---|---|
| `mv_coverage_gap_yearly` | 106 ms | 2.9 ms | 36× |
| `mv_hour_month_profile` | 5,154 ms | 15 ms | 354× |
| `mv_rule_comparison` | 57 ms | 0.3 ms | 188× |
| `mv_decade_shift` | 4,497 ms | 2.5 ms | 1,773× |

The views are refreshed once per pipeline run, so Power BI and analysts read small precomputed tables instead of re-aggregating millions of rows.

## 3. Row store (PostgreSQL) vs column store (DuckDB on gold Parquet)

Query: stop-work hours and mean WBGT per year over the full hourly history.

| Engine | Storage | Size on disk | Time |
|---|---|---|---|
| PostgreSQL | row store (+ indexes) | 5.42 GB | 1,680 ms |
| DuckDB | Parquet column store | 0.62 GB | 413 ms |

The column store answers this scan-and-aggregate question **4× faster** from **9× less storage**, because it reads only the 3 columns the query needs and they are compressed.

**Why the warehouse is still PostgreSQL:** the dashboard never scans raw hours. It reads small materialized views (section 2), and Postgres adds what DuckDB lacks for this role: concurrent users, read-only roles, primary/foreign keys, upserts for idempotent loads, and a server Power BI connects to directly. Columnar storage is used where it helps, in the lake (Parquet), which Spark scans for the heavy transformations.
