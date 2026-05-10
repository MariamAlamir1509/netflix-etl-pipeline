from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta


with DAG(
    # ── CHANGE 1: New unique DAG ID for the Netflix pipeline ──────────────────
    dag_id="Netflix_ETL_Pipeline1",
    start_date=datetime(2024, 6, 1),
    schedule_interval="0 0 * * *",
    catchup=False
) as dag:

    # ── TASK 1: Ingest JSON files from raw_title_pings → Bronze HDFS ─────────
    # CHANGE: script e.py → e_netflix.py
    task1 = BashOperator(
        task_id="Extracting_data",
        bash_command="docker exec spark-jupyter spark-submit /home/jovyan/work/project/e_netflix.py"
    )

    # ── TASK 2: Archive processed JSON files so they aren't re-ingested ───────
    # CHANGE: raw_sensor_pings → raw_title_pings
    # CHANGE: processed_sensor_pings → processed_title_pings
    task2 = BashOperator(
        task_id="moving_processed_data_to_archive",
        bash_command=(
            "docker exec spark-jupyter sh -c "
            "'mkdir -p /home/jovyan/work/project/data/processed_title_pings && "
            "mv /home/jovyan/work/project/data/raw_title_pings/*.json "
            "/home/jovyan/work/project/data/processed_title_pings/ || true '"
        )
    )

    # ── TASK 3: Transform Bronze Parquet → Gold Star Schema (3 dims + 1 fact) ─
    # CHANGE: t.py → t_netflix.py
    task3 = BashOperator(
        task_id="Transformation",
        bash_command=(
            "docker exec spark-jupyter spark-submit /home/jovyan/work/project/t_netflix.py"
        )
    )

    # ── TASK 4: Archive Bronze Parquet files after transformation ─────────────
    # CHANGE: bronze/sensor_data → bronze/titles_data
    # CHANGE: archived_data kept the same name (generic enough)
    task4 = BashOperator(
        task_id="moving_data_to_archive_hdfs",
        bash_command=(
            "docker exec hadoop-namenode hdfs dfs -mkdir -p "
            "/user/root/datalake/bronze/archived_data/ && "
            "docker exec hadoop-namenode hdfs dfs -mv "
            "/user/root/datalake/bronze/titles_data/*.parquet "
            "/user/root/datalake/bronze/archived_data/ || true"
        )
    )

    # ── TASK 5: Load Gold tables from HDFS → Snowflake ───────────────────────
    # CHANGE: l.py → l_netflix.py
    # Snowflake packages remain the same (connector versions unchanged)
    task5 = BashOperator(
        task_id="Loading",
        bash_command=(
            "docker exec spark-jupyter spark-submit "
            "--packages net.snowflake:spark-snowflake_2.12:2.12.0-spark_3.4,"
            "net.snowflake:snowflake-jdbc:3.15.0 "
            "/home/jovyan/work/project/l_netflix.py"
        )
    )

    # ── Pipeline execution order (unchanged) ─────────────────────────────────
    task1 >> task2 >> task3 >> task4 >> task5
