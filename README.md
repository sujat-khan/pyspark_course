# PySpark & Delta Lake Course Notes

Hands-on notebooks covering core **PySpark**, **Spark SQL**, **Delta Lake**, and **Databricks** workflows — with side-by-side PySpark/SQL examples, bundled sample datasets, local Spark UI demos, and a data engineering roadmap tracker.

> **Format note:** Most `.py` files use the [Databricks notebook source format](https://docs.databricks.com/en/notebooks/source/index.html) (`# Databricks notebook source`, `# COMMAND ----------`, `# MAGIC %sql`). Local Jupyter notebooks (`.ipynb`) are included in [`01 PySpark/04 UI Demo`](01%20PySpark/04%20UI%20Demo).

---

## Repository Structure

```text
pyspark_course/
├── 01 PySpark/
│   ├── 01 Read Sources/       # CSV, JSON, Parquet, Text, Binary, Corrupted Records, JDBC + sample files
│   ├── 02 Transformations/    # Basic ops, data types, aggregations, windows, complex types (PySpark + SQL)
│   ├── 03 Join/               # All join types (PySpark + SQL) and broadcast join strategies
│   ├── 04 UI Demo/            # Spark UI inspection, cache(), persist(), StorageLevel (.py & .ipynb)
│   ├── 05 Write Data/         # Write formats/modes/partitioning and Delta MERGE INTO
│   └── 06 UDF/                # Python and Scala UDF registration and usage
├── 02 Delta Lake/             # ACID, history, schema evolution, time travel, OPTIMIZE, CLONE, clustering, CDF
├── 03 Databricks Ad hoc/      # Notebook Debug Mode and DQX data quality framework
└── Data Engineer Roadmap - Progress Tracker.xlsx
```

---

## Curriculum Overview

### 01 PySpark

| Module | Notebooks | What You'll Learn |
| :--- | :--- | :--- |
| **01 Read Sources** | [Spark Read CSV.py](01%20PySpark/01%20Read%20Sources/Spark%20Read%20CSV.py), [Spark Read Json.py](01%20PySpark/01%20Read%20Sources/Spark%20Read%20Json.py), [Spark Read Write Parquet.py](01%20PySpark/01%20Read%20Sources/Spark%20Read%20Write%20Parquet.py), [Text Files.py](01%20PySpark/01%20Read%20Sources/Text%20Files.py), [Spark Corrupted Records.py](01%20PySpark/01%20Read%20Sources/Spark%20Corrupted%20Records.py), [JDBC.py](01%20PySpark/01%20Read%20Sources/JDBC.py) | Headers, `inferSchema`, explicit DDL & `StructType` schemas, custom delimiters/quotes/escapes, multiline CSV & JSON, `wholetext` & `binaryFile`, `PERMISSIVE` / `DROPMALFORMED` / `badRecordsPath`, JDBC reads (`query` & `dbtable`) |
| **02 Transformations** | [1 Basic.py](01%20PySpark/02%20Transformations/1%20Basic.py), [2 Types of Data.py](01%20PySpark/02%20Transformations/2%20Types%20of%20Data.py), [3 Aggregations.py](01%20PySpark/02%20Transformations/3%20Aggregations.py), [4 Complex Types.py](01%20PySpark/02%20Transformations/4%20Complex%20Types.py) | Side-by-side **PySpark & SQL**: `select`/`expr`/`selectExpr`, casting, filtering, `union`, `orderBy`, `repartition`/`coalesce`, temp views; booleans, numbers, strings, regex, dates/timestamps, nulls; `groupBy`/`having`, `collect_set`/`collect_list`, window functions (`row_number`, `rank`, `dense_rank`); `ArrayType`, `explode`, `StructType`, `get_json_object`, `from_json` |
| **03 Join** | [Join Types.py](01%20PySpark/03%20Join/Join%20Types.py), [Join Strategies.py](01%20PySpark/03%20Join/Join%20Strategies.py) | `inner`, `outer`, `left_outer`, `right_outer`, `left_semi`, `left_anti`, and `cross` joins in PySpark & SQL, handling duplicate columns, `spark.sql.autoBroadcastJoinThreshold`, `.explain()`, and broadcast hints (`.hint("broadcast")` / `/*+ BROADCAST(...) */`) |
| **04 UI Demo** | [UI Demo.py](01%20PySpark/04%20UI%20Demo/UI%20Demo.py), [UI Demo.ipynb](01%20PySpark/04%20UI%20Demo/UI%20Demo.ipynb), [UI Demo cache.ipynb](01%20PySpark/04%20UI%20Demo/UI%20Demo%20cache.ipynb) | Running joins locally, launching and finding the Spark UI, comparing `cache()`, `persist()`, and `StorageLevel.MEMORY_AND_DISK` |
| **05 Write Data** | [Write Options.py](01%20PySpark/05%20Write%20Data/Write%20Options.py), [Merge Into.py](01%20PySpark/05%20Write%20Data/Merge%20Into.py) | File formats, writing tables, write modes, partitioning, and Delta `MERGE INTO` upserts/deletes with audit timestamps |
| **06 UDF** | [UDF.py](01%20PySpark/06%20UDF/UDF.py) | Writing and registering custom Python and Scala UDFs (`spark.udf.register`) and calling them from `expr()` and SQL |

**Bundled sample datasets** (under [`01 PySpark/01 Read Sources`](01%20PySpark/01%20Read%20Sources)):
- `csv files/` — `sales.csv`, `sales_no_header.csv`, `sales_pipe.csv`, `sales_pipe_single_quote.csv`, `sales_pipe_single_quote_escape.csv`, `sales_pipe_single_quote_escape_multiline.csv`, `sales_corrupted.csv`
- `json_files/` — `sales_single_line.json`, `sales_multi_line.json`, `sales_corrupted.json`
- `log_files/` — `log1.txt`, `log2.txt`

### 02 Delta Lake

| Notebook | Topics Covered |
| :--- | :--- |
| [01 Delta Lake Overview.py](02%20Delta%20Lake/01%20Delta%20Lake%20Overview.py) | Creating Delta tables, `DESCRIBE HISTORY`, schema evolution (`mergeSchema`), time travel (`VERSION AS OF`), `RESTORE`, `MERGE INTO` |
| [02 Optimize and Vacuum.py](02%20Delta%20Lake/02%20Optimize%20and%20Vacuum.py) | `OPTIMIZE` file compaction, `ZORDER BY`, `VACUUM` (`DRY RUN` & retention) |
| [03 Clone Shallow vs Deep.py](02%20Delta%20Lake/03%20Clone%20Shallow%20vs%20Deep.py) | `SHALLOW CLONE` vs. `DEEP CLONE` |
| [04 Liquid Clustering.py](02%20Delta%20Lake/04%20Liquid%20Clustering.py) | Partitioned Delta tables vs. `CLUSTER BY` liquid clustering + `OPTIMIZE` |
| [05 Change Data Feed.py](02%20Delta%20Lake/05%20Change%20Data%20Feed.py) | Enabling `delta.enableChangeDataFeed`, running inserts/updates/deletes, reading CDF changes, altering table properties |

### 03 Databricks Ad hoc

| Notebook | Topics Covered |
| :--- | :--- |
| [Debug Mode.py](03%20Databricks%20Ad%20hoc/Debug%20Mode.py) | Databricks notebook debugger: breakpoints, step execution, variable inspection, troubleshooting |
| [DQX_DEMO.py](03%20Databricks%20Ad%20hoc/DQX_DEMO.py) | Databricks DQX data quality framework: deployment options, rule inference, YAML-defined checks, quarantining bad records |

### Progress Tracker

- [Data Engineer Roadmap - Progress Tracker.xlsx](Data%20Engineer%20Roadmap%20-%20Progress%20Tracker.xlsx) — spreadsheet to track learning progress across data engineering topics.

---

## Quick Start

### Option 1: Run on Databricks (Recommended for most notebooks)

The `.py` notebooks import cleanly as Databricks notebooks and expect Unity Catalog resources:

1. In Databricks, add this repository as a **Git folder** (Repos):
   ```text
   https://github.com/sujat-khan/pyspark_course.git
   ```
2. Check the dataset/table paths referenced by the module you run:
   - `01 Read Sources/` reads from `/Volumes/training/my_volume/my_volume/...` — upload the bundled files from `csv files/`, `json_files/`, and `log_files/` to your own Volume and update the paths.
   - `02 Transformations/` queries the built-in Databricks sample catalog (`samples.bakehouse.sales_franchises`, `samples.bakehouse.sales_transactions`).
   - `02 Delta Lake/` and `05 Write Data/Merge Into.py` write to `training.delta_demo.*` and `test.test_schema.*` — update the catalog/schema names to match your workspace.
   - `JDBC.py` uses placeholder values (`<your url>`, `"Your Token"`) — plug in your own SQL warehouse details or use Databricks secrets.

### Option 2: Run Locally with Jupyter

Best for [`UI Demo.ipynb`](01%20PySpark/04%20UI%20Demo/UI%20Demo.ipynb), [`UI Demo cache.ipynb`](01%20PySpark/04%20UI%20Demo/UI%20Demo%20cache.ipynb), and experimenting with PySpark DataFrames.

**Prerequisites:** Python 3.x and Java (JDK 17+ recommended for PySpark 4.x; tested locally with Python 3.13.14 & PySpark 4.3.0).

```bash
# 1. Create and activate a virtual environment
python -m venv .venv
# Windows (PowerShell)
.\.venv\Scripts\Activate.ps1
# macOS / Linux
source .venv/bin/activate

# 2. Install PySpark and Jupyter
pip install pyspark ipykernel jupyter

# 3. Launch Jupyter (or open the .ipynb files in VS Code with the .venv kernel)
jupyter lab
```

**Checking the Spark UI locally:**

While your `SparkSession` is active, open the URL printed by:

```python
print(spark.sparkContext.uiWebUrl)
```

Usually this is `http://localhost:4040` (PySpark automatically moves to `4041`, `4042`, etc., if another session is already using `4040`). The UI shuts down as soon as the `SparkSession` stops.

**Adapting Databricks `.py` notebooks for local PySpark:**
- Initialize a session with `SparkSession.builder.appName("...").getOrCreate()`
- Replace Databricks `display(df)` with `df.show()`
- Replace `/Volumes/...` paths with the local paths under `01 PySpark/01 Read Sources/`
- Run `# MAGIC %sql` cells using `spark.sql("""...""").show()`

---

## Good to Know

- **Caching is lazy:** Calling `df.cache()` or `df.persist(StorageLevel.MEMORY_AND_DISK)` only marks the DataFrame for storage. It won't appear in the Spark UI **Storage** tab until an action (like `show()` or `count()`) triggers execution.
- **Keep secrets out of Git:** Never commit real Databricks access tokens or JDBC credentials into [JDBC.py](01%20PySpark/01%20Read%20Sources/JDBC.py) — use environment variables or Databricks secrets (`dbutils.secrets.get`).
- **Keep notebooks clean:** Consider adding a `.gitignore` for `.venv/`, `myvenv/`, and `.ipynb_checkpoints/` if you don't already ignore them globally.
