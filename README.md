<<<<<<< HEAD
# 🎬 Netflix Data Engineering Pipeline

A production-grade **ETL (Extract → Transform → Load)** pipeline built with **Apache Spark**, **Hadoop HDFS**, **Apache Airflow**, and **Snowflake**. The pipeline ingests Netflix catalog data, simulates real-time streaming, processes it through a Bronze → Gold data lakehouse architecture, and loads a **Star Schema** into Snowflake for analytics.

---

## 📐 Architecture Overview

```
titles.csv  ──┐
               ├──► Simulator (Jupyter) ──► raw_title_pings/ (JSON)
credits.csv ──┘         │
                         │
                    e_netflix.py  ──► HDFS Bronze (Parquet)
                         │
                    t_netflix.py  ──► HDFS Gold (Star Schema)
                         │
                    l_netflix.py  ──► Snowflake (GOLD_LAYER)
                         │
               Orchestrated by Apache Airflow DAG
```

### Data Lakehouse Layers

| Layer  | Path                                        | Format  | Description                        |
|--------|---------------------------------------------|---------|------------------------------------|
| Bronze | `hdfs://.../datalake/bronze/titles_data/`   | Parquet | Raw ingested data, no transformation |
| Gold   | `hdfs://.../datalake/gold/netflix/`         | Parquet | Star schema — ready for analytics  |

### Star Schema (Snowflake — GOLD_LAYER)

```
         DIM_TIME          DIM_SOURCE
            │                  │
            └──────┬───────────┘
                   │
            FACT_TITLE_SCORES
                   │
            DIM_TITLE
```

| Table              | Type      | Description                                      |
|--------------------|-----------|--------------------------------------------------|
| `DIM_TIME`         | Dimension | Calendar dates 2024–2030 (date_key, year, month…) |
| `DIM_SOURCE`       | Dimension | Ingestion feed metadata (NETFLIX-FEED-1…5)       |
| `DIM_TITLE`        | Dimension | Descriptive attributes of each Netflix title     |
| `FACT_TITLE_SCORES`| Fact      | Measurable metrics: IMDb score, TMDB score, votes |

---

## 📁 Project Structure

```
netflix-etl-pipeline/
│
├── data/
│   ├── titles.csv                        # Netflix titles source data (5,850 rows)
│   ├── credits.csv                       # Cast & crew data
│   ├── raw_title_pings/                  # Landing zone for simulator output (JSON)
│   └── processed_title_pings/            # Archive after extraction
│
├── simulateRealWorldData_netflix.ipynb   # Simulates real-time data feed
├── e_netflix.py                          # Extract — JSON → HDFS Bronze (Parquet)
├── t_netflix.py                          # Transform — Bronze → Gold (Star Schema)
├── l_netflix.py                          # Load — Gold → Snowflake
├── ETLPipeline_netflix.py                # Apache Airflow DAG (orchestrator)
├── snowflake_grants_fix.sql              # Snowflake DB setup & permissions
└── README.md
```

---

## 📊 Dataset

The source data is the **Netflix Movies and TV Shows** dataset.

| File          | Rows   | Description                              |
|---------------|--------|------------------------------------------|
| `titles.csv`  | 5,850  | Movies & shows with ratings and metadata |
| `credits.csv` | 77,801 | Cast and crew for each title             |

### titles.csv Columns

| Column                | Type    | Description                                      |
|-----------------------|---------|--------------------------------------------------|
| `id`                  | String  | Netflix title ID (e.g. `tm84618`)                |
| `title`               | String  | Title name                                       |
| `type`                | String  | `MOVIE` or `SHOW`                                |
| `description`         | String  | Short synopsis                                   |
| `release_year`        | Integer | Year of release (1945–2022)                      |
| `age_certification`   | String  | Rating (R, PG-13, TV-MA, etc.)                   |
| `runtime`             | Integer | Duration in minutes                              |
| `genres`              | String  | List of genres e.g. `['drama', 'crime']`         |
| `production_countries`| String  | List of country codes e.g. `['US', 'GB']`        |
| `seasons`             | Float   | Number of seasons (NULL for movies)              |
| `imdb_id`             | String  | IMDb title ID                                    |
| `imdb_score`          | Float   | IMDb rating (1.5–9.6)                            |
| `imdb_votes`          | Float   | Number of IMDb votes                             |
| `tmdb_popularity`     | Float   | TMDB popularity index                            |
| `tmdb_score`          | Float   | TMDB rating                                      |

---

## ⚙️ Tech Stack

| Tool              | Version    | Purpose                              |
|-------------------|------------|--------------------------------------|
| Apache Spark      | 3.4        | Distributed data processing          |
| Hadoop HDFS       | 3.x        | Distributed file storage             |
| Apache Airflow    | 2.x        | Pipeline orchestration               |
| Snowflake         | —          | Cloud data warehouse                 |
| PySpark           | 3.4        | Python API for Spark                 |
| Pandas            | 2.x        | CSV loading in simulator             |
| Docker            | —          | Container runtime for all services   |
| Jupyter           | —          | Simulator notebook environment       |

---

## 🚀 How to Run

### Prerequisites

- Docker & Docker Compose installed
- A Snowflake account
- Airflow running locally or on a server

### Step 1 — Set up Snowflake

Run the SQL setup script in your Snowflake worksheet:

```sql
-- Creates warehouse, database, schema, all 4 tables, and grants
-- See: snowflake_grants_fix.sql
```

### Step 2 — Configure Snowflake credentials

Open `l_netflix.py` and update:

```python
sf_options = {
    "sfURL":      "YOUR-ACCOUNT.snowflakecomputing.com",
    "sfUser":     "YOUR_USERNAME",
    "sfPassword": "YOUR_PASSWORD",
    "sfDatabase": "NETFLIX_DATA_DB",
    "sfSchema":   "GOLD_LAYER",
    "sfWarehouse":"NETFLIX_WH"
}
```

### Step 3 — Simulate real-time data

Run the Jupyter notebook:

```bash
# Open Jupyter and run simulateRealWorldData_netflix.ipynb
# This drops JSON files into data/raw_title_pings/ every 2 seconds
```

### Step 4 — Trigger the Airflow DAG

In the Airflow UI, find **`Netflix_ETL_Pipeline1`** and click **Trigger DAG**.

The pipeline runs 5 tasks in order:

```
Extract → Archive JSON → Transform → Archive Bronze → Load to Snowflake
```

### Step 5 — Query your data in Snowflake

```sql
SELECT
    t.title,
    t.type,
    t.genres,
    f.imdb_score,
    f.tmdb_popularity,
    d.year,
    d.month
FROM FACT_TITLE_SCORES f
JOIN DIM_TITLE  t ON f.id        = t.id
JOIN DIM_TIME   d ON f.date_key  = d.date_key
JOIN DIM_SOURCE s ON f.source_id = s.source_id
ORDER BY f.imdb_score DESC;
```

---

## 🔄 Pipeline Flow (Airflow Tasks)

| Task # | Task ID                          | Script           | What it does                              |
|--------|----------------------------------|------------------|-------------------------------------------|
| 1      | `Extracting_data`                | `e_netflix.py`   | JSON → HDFS Bronze Parquet                |
| 2      | `moving_processed_data_to_archive` | bash command   | Archive processed JSONs                   |
| 3      | `Transformation`                 | `t_netflix.py`   | Bronze → Gold Star Schema                 |
| 4      | `moving_data_to_archive_hdfs`    | bash command     | Archive Bronze Parquet in HDFS            |
| 5      | `Loading`                        | `l_netflix.py`   | Gold Parquet → Snowflake                  |

---

## 📌 Key Design Decisions

- **Bronze → Gold architecture** — Raw data is always preserved in Bronze before any transformation, enabling reprocessing if logic changes.
- **Atomic Swap loading** — Dimension tables in Snowflake are swapped via `ALTER TABLE ... SWAP WITH ...` to guarantee zero-downtime, consistent updates.
- **Incremental append for facts** — `FACT_TITLE_SCORES` only appends new records, preserving full history.
- **coalesce(4)** — Prevents the Small File Problem in HDFS by merging partitions before writing.
- **Static dim_time** — Generated once for 2024–2030 and never reloaded, saving compute on every run.
- **Explicit Spark schema** — JSON is read with a predefined schema instead of schema inference for better performance and error catching.

---

## 👤 Author

> Add your name, LinkedIn, and contact info here.

---

## 📄 License

This project is licensed under the MIT License.
=======
# netflix-etl-pipeline
Netflix data engineering ETL pipeline using Spark, Hadoop, Airflow &amp; Snowflake
>>>>>>> 28ce224b3a64c8d4f2a14085234cd27485094a9d
