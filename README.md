# Polars scan_iceberg Sort Order Issue

This repository is a minimal reproducible example showcasing an issue in Polars' `pl.scan_iceberg` function where sorted Parquet files from an Iceberg table are not merge-sorted when read, resulting in an unsorted DataFrame.

---

## Prerequisites

- [Docker](https://docs.docker.com/)
- [Docker Compose](https://docs.docker.com/compose/)

---

## Getting Started

### 1. Start the Containers
To set up the Iceberg REST catalog, MinIO (S3 storage), and the Apache Spark environment, build and start the containers:

```bash
docker compose up -d --build
```

### 2. Run the Reproduction Script
Once the containers are running and healthy, execute the reproduction script inside the `spark-iceberg` container:

```bash
docker exec -it spark-iceberg python /app/main.py
```

---

## Issue Explanation

### What the Script Does:
1. **Creates a sorted Iceberg table** via PySpark with a defined write order constraint:
   ```sql
   CREATE TABLE demo.polars.test_table (
       a bigint NOT NULL
   ) USING iceberg;
   
   ALTER TABLE demo.polars.test_table SET IDENTIFIER FIELDS a;
   ALTER TABLE demo.polars.test_table WRITE ORDERED BY a;
   ```
2. **Inserts data in multiple batches** using Spark's `MERGE INTO`. Each batch is internally sorted. Because these are written in separate transactions, each transaction writes its own sorted Parquet file into MinIO.
3. **Reads the data using Polars**:
   ```python
   pl.scan_iceberg(table, storage_options=storage_options)
   ```
4. **Validates the sort order** on the collected DataFrame.

### Observed Behavior:
Running the script outputs:
```text
Dataframe is sorted: False
Batch is sorted: True
Batch is sorted: True
Batch is sorted: True
Batch is sorted: True
Batch is sorted: True
```

The underlying Parquet files themselves are internally sorted (indicated by `Batch is sorted: True`), but when Polars scans the Iceberg table, it simply concatenates the files rather than performing a **merge-sort** on them. Consequently, the resulting overall DataFrame is unsorted (`Dataframe is sorted: False`).

### Expected Behavior:
When scanning an Iceberg table that has a defined sort order (`WRITE ORDERED BY`), Polars should ideally preserve or enforce this sort order by merge-sorting the underlying sorted Parquet files upon reading, or at least provide an option to do so, instead of returning an unsorted DataFrame.
