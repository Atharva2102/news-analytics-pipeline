from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from pathlib import Path
import os
import sys

PROJECT_ROOT = Path(os.getenv("NEWS_PIPELINE_HOME", Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(PROJECT_ROOT))

default_args = {
    "owner": "atharva_parab",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

def run_cleaning():
    from transformation.pyspark_cleaner import run_cleaning_job
    run_cleaning_job()

def run_sentiment():
    from transformation.sentiment_enricher import run_sentiment_job
    run_sentiment_job()

def run_postgres_load():
    from transformation.postgres_loader import run_postgres_load_job
    run_postgres_load_job()

def run_neon_sync():
    from transformation.neon_sync import main
    main()

with DAG(
    dag_id="news_pipeline",
    default_args=default_args,
    description="Daily news pipeline: clean + sentiment + Postgres + dbt + Neon sync",
    schedule_interval="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["news", "etl"],
) as dag:

    clean_task = PythonOperator(
        task_id="clean_bronze_to_silver",
        python_callable=run_cleaning,
    )

    sentiment_task = PythonOperator(
        task_id="enrich_with_sentiment",
        python_callable=run_sentiment,
    )

    postgres_load_task = PythonOperator(
        task_id="load_gold_to_postgres",
        python_callable=run_postgres_load,
    )

    dbt_task = BashOperator(
        task_id="run_dbt_models",
        bash_command="dbt run --profiles-dir . && dbt test --profiles-dir .",
        cwd=str(PROJECT_ROOT / "news_pipeline"),
    )

    neon_sync_task = PythonOperator(
        task_id="sync_to_neon",
        python_callable=run_neon_sync,
    )

    clean_task >> sentiment_task >> postgres_load_task >> dbt_task >> neon_sync_task
