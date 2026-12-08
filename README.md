# End-to-End ETL Pipeline with PySpark

A small, self-contained learning project that walks through a complete **Extract → Transform → Load** pipeline using Apache Spark (PySpark). It uses the classic **medallion architecture** — raw, silver, and gold layers — to turn two simple datasets into a customer revenue summary.

Everything runs locally; no external downloads or database setup required. Just open the notebook and run the cells top to bottom.

---

## What this project demonstrates

- Creating a local `SparkSession` in `local[*]` mode
- Building DataFrames from Python data and writing them to disk as CSV
- **Extract** — reading raw CSV files back with schema inference
- **Transform** — deduplication, null handling, filtering, and joining
- **Load** — persisting results as Parquet in silver and gold layers
- Performing a grouped aggregation (`sum` of order amounts per customer)
- Basic data-quality checks (counts, invalid records, duplicates)

---

## Pipeline overview

```
        customers (list)              orders (list)
               │                          │
               ▼                          ▼
        ┌─────────────────────────────────────┐
        │         RAW  (CSV on disk)          │   data/raw/
        └─────────────────────────────────────┘
               │                          │
               ▼                          ▼
        ┌─────────────────────────────────────┐
        │   TRANSFORM: dedupe, drop nulls,    │
        │   filter invalid amounts, join      │
        └─────────────────────────────────────┘
               │                          │
               ▼                          ▼
        ┌─────────────────────────────────────┐
        │        SILVER  (Parquet)            │   data/silver/
        └─────────────────────────────────────┘
                          │
                          ▼
        ┌─────────────────────────────────────┐
        │  AGGREGATE: revenue per customer    │
        └─────────────────────────────────────┘
                          │
                          ▼
        ┌─────────────────────────────────────┐
        │         GOLD  (Parquet)             │   data/gold/
        └─────────────────────────────────────┘
```

| Layer  | Format  | Purpose                                              |
| ------ | ------- | ---------------------------------------------------- |
| Raw    | CSV     | Land the source data exactly as received             |
| Silver | Parquet | Clean, de-duplicated, validated, joined data         |
| Gold   | Parquet | Business-ready aggregate for reporting/analytics     |

---

## Sample data

**Customers**

| customer_id | name  | city       |
| ----------- | ----- | ---------- |
| 101         | Sahal | Kozhikode  |
| 102         | Arun  | Kochi      |
| 103         | Rahul | Kannur     |
| 104         | Akhil | Malappuram |

**Orders**

| order_id | customer_id | product | amount |
| -------- | ----------- | ------- | ------ |
| 1        | 101         | Laptop  | 55000  |
| 2        | 102         | Mobile  | 25000  |
| 3        | 103         | Tablet  | 15000  |
| 4        | 101         | Mobile  | 30000  |
| 5        | 104         | Laptop  | 60000  |

**Gold output — total revenue per customer**

| customer_id | name  | city       | total_revenue |
| ----------- | ----- | ---------- | ------------- |
| 101         | Sahal | Kozhikode  | 85000         |
| 102         | Arun  | Kochi      | 25000         |
| 103         | Rahul | Kannur     | 15000         |
| 104         | Akhil | Malappuram | 60000         |

---

## Getting started

### Prerequisites

- Python 3.8+
- Java 8, 11, or 17 (required by Spark)
- PySpark and Jupyter

### Install

```bash
# Optional: use a virtual environment
python3 -m venv .venv
source .venv/bin/activate

pip install pyspark jupyter
```

> **Tip:** Verify Java is available with `java -version`. If Spark complains about Java, set `JAVA_HOME` to your JDK installation.

### Run the notebook

```bash
jupyter notebook End_to_End_ETL_Pipeline.ipynb
```

Or with JupyterLab:

```bash
jupyter lab End_to_End_ETL_Pipeline.ipynb
```

Then run all cells from top to bottom (`Kernel → Restart & Run All`).

---

## Project structure

```
ETL/
├── End_to_End_ETL_Pipeline.ipynb   # The complete pipeline
├── README.md                       # You are here
└── data/                           # Created at runtime (not committed)
    ├── raw/
    │   ├── customers/              # CSV
    │   └── orders/                 # CSV
    ├── silver/
    │   ├── customers/              # Parquet
    │   └── orders/                 # Parquet
    └── gold/
        └── customer_revenue/       # Parquet
```

The `data/` directories are created automatically by the notebook, so you can delete them at any time and re-run to regenerate everything from scratch.

---

## Step-by-step walkthrough

1. **Start Spark** — create a `SparkSession` named `ETL_Pipeline` using all local cores.
2. **Create source DataFrames** — build `customers` and `orders` from Python tuples.
3. **Create the folder structure** — `data/raw`, `data/silver`, `data/gold`.
4. **Extract / land raw data** — write both DataFrames to CSV with headers.
5. **Read raw data back** — load the CSVs with `header` and `inferSchema` enabled.
6. **Clean the data** — drop duplicate IDs and rows with missing keys, and filter out non-positive order amounts.
7. **Validate** — print record counts, invalid orders, and duplicate orders.
8. **Load silver** — write cleaned DataFrames to Parquet.
9. **Join** — inner-join customers and orders on `customer_id`.
10. **Aggregate** — group by customer and sum `amount` into `total_revenue`.
11. **Load gold** — write the final aggregate to Parquet.

---

## Inspecting the output

The gold layer is Parquet, so read it back with Spark:

```python
gold = spark.read.parquet("data/gold/customer_revenue")
gold.show()
```

Because Parquet is a directory of part files, avoid opening it as a single file in a text editor. Use Spark (or another Parquet-aware tool) instead.

---

## Notes and limitations

This is intentionally a **learning** project, so a few things are simplified:

- Data is generated in code rather than read from real sources (S3, Kafka, a database, etc.).
- Schema inference is convenient but not production-safe — real pipelines should define explicit schemas.
- `local[*]` runs on a single machine; a cluster would use a master URL such as `spark://host:7077` or YARN/Kubernetes.
- Output uses `overwrite` mode, which is fine here but should be chosen carefully in production.

## Ideas for extending it

- Add a `products` dataset and compute revenue by product or city.
- Introduce intentionally dirty rows (nulls, negatives, duplicates) to make the cleaning step meaningful.
- Parameterize input/output paths with command-line arguments or a config file.
- Schedule the job with Apache Airflow or a cron job.
- Add unit tests using `pytest` and a local Spark session.
- Write the gold layer to a warehouse table (Delta Lake, Hive, or PostgreSQL).

---

## License

Free to use for learning and experimentation.
