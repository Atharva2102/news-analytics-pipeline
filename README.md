# Real-Time News Analytics Pipeline

End-to-end data engineering pipeline for ingesting live news, streaming it through Kafka, processing it with PySpark, enriching it with sentiment analysis, modeling it with dbt, and serving analytics through Streamlit.

![Status](https://img.shields.io/badge/Status-Local%20Ready-brightgreen)
![Python](https://img.shields.io/badge/Python-3.12-blue)
![PySpark](https://img.shields.io/badge/PySpark-3.5.0-orange)
![Kafka](https://img.shields.io/badge/Kafka-7.4.0-black)
![dbt](https://img.shields.io/badge/dbt-Postgres-red)
![Airflow](https://img.shields.io/badge/Airflow-2.9.0-017CEE)

## Dashboard Preview

The Streamlit dashboard summarizes the pipeline output with KPI metrics, sentiment breakdowns, category volume, source activity, trend lines, and a filterable article table.

![Dashboard overview](docs/Screenshot%202026-06-08%20104811.png)

![Daily sentiment trend and top sources](docs/Screenshot%202026-06-08%20104804.png)

![Article explorer](docs/Screenshot%202026-06-08%20104939.png)

## Architecture

```text
NewsAPI top headlines
  -> Kafka producer
  -> Kafka topic: raw_news
  -> PySpark Structured Streaming
  -> Cloudflare R2 bronze layer: raw JSON
  -> PySpark cleaner
  -> Cloudflare R2 silver layer: cleaned Parquet
  -> DistilBERT sentiment enricher
  -> Cloudflare R2 gold layer: enriched Parquet
  -> Local PostgreSQL: raw_gold_articles
  -> dbt: staging, dimension, fact, aggregate models
  -> Neon PostgreSQL
  -> Streamlit dashboard
```

Airflow can orchestrate the batch side of the workflow:

```text
bronze -> silver -> gold -> local Postgres -> dbt run/test -> Neon sync
```

The live Kafka ingestion and Spark streaming consumer are long-running processes and are normally started separately.

## Project Structure

```text
.
├── ingestion/
│   ├── kafka_producer.py              # NewsAPI -> Kafka raw_news topic
│   └── spark_streaming_consumer.py    # Kafka -> R2 bronze JSON
├── transformation/
│   ├── pyspark_cleaner.py             # R2 bronze -> R2 silver
│   ├── sentiment_enricher.py          # R2 silver -> R2 gold
│   ├── postgres_loader.py             # R2 gold -> local PostgreSQL
│   └── neon_sync.py                   # local PostgreSQL -> Neon
├── airflow/dags/
│   └── news_pipeline_dag.py           # batch orchestration DAG
├── news_pipeline/                     # dbt project
│   ├── profiles.yml
│   └── models/
│       ├── staging/stg_articles.sql
│       └── marts/
│           ├── dim_sources.sql
│           ├── fact_articles.sql
│           └── agg_daily_trends.sql
├── dashboard/
│   └── app.py                         # Streamlit dashboard
├── docker-compose.yml                 # Kafka, Postgres, Kafka UI, Metabase
└── .env.example                       # environment variable template
```

## Prerequisites

- Python 3.12
- Docker Desktop
- Java 17
- NewsAPI key
- Cloudflare R2 bucket and credentials
- Neon PostgreSQL connection string, if you want cloud sync and the hosted dashboard flow

## Setup

Create and activate a virtual environment:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

On Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Create your local environment file:

```bash
cp .env.example .env
```

Fill in:

```env
NEWSAPI_KEY=
R2_ACCESS_KEY_ID=
R2_SECRET_ACCESS_KEY=
R2_BUCKET=
R2_ENDPOINT=
POSTGRES_PASSWORD=newspassword
NEON_CONNECTION_STRING=
```

## Spark JARs

Create `infra/jars` and download the required Spark, Kafka, Hadoop S3A, AWS, and Postgres JDBC JARs into it.

```bash
mkdir -p infra/jars
cd infra/jars
wget https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.0/spark-sql-kafka-0-10_2.12-3.5.0.jar
wget https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.0/spark-token-provider-kafka-0-10_2.12-3.5.0.jar
wget https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar
wget https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar
wget https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
wget https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar
wget https://jdbc.postgresql.org/download/postgresql-42.7.3.jar
```

The Spark scripts now discover JARs from `infra/jars` automatically. You can override this with `SPARK_JARS_DIR` or `SPARK_JARS` in `.env`.

## Start Local Infrastructure

```bash
docker compose up -d
```

Services:

- Kafka: `localhost:9092`
- Kafka UI: `http://localhost:8080`
- PostgreSQL: `localhost:5433`
- Metabase: `http://localhost:3000`

These are local development links. They point to services running on your own machine after Docker Compose starts the stack: Kafka handles streaming messages, Kafka UI lets you inspect topics, PostgreSQL stores the modeled dashboard tables, and Metabase is available for optional BI exploration. They are not public deployment URLs.

## Run The Pipeline

Start the producer:

```bash
python ingestion/kafka_producer.py
```

Start the streaming consumer in another terminal:

```bash
python ingestion/spark_streaming_consumer.py
```

Run the batch transformation steps:

```bash
python transformation/pyspark_cleaner.py
python transformation/sentiment_enricher.py
python transformation/postgres_loader.py
```

Run dbt:

```bash
cd news_pipeline
dbt run --profiles-dir .
dbt test --profiles-dir .
cd ..
```

Sync modeled tables to Neon:

```bash
python transformation/neon_sync.py
```

Launch the dashboard:

```bash
streamlit run dashboard/app.py
```

## dbt Models

| Model | Materialization | Description |
| --- | --- | --- |
| `stg_articles` | View | Cleaned and normalized articles from `public.raw_gold_articles` |
| `dim_sources` | Table | Source-level dimension table |
| `fact_articles` | Table | Main article fact table joined to sources |
| `agg_daily_trends` | Table | Daily category and sentiment aggregates |

Data quality tests cover article IDs, required fields, and accepted sentiment labels.

## Notes

- The producer polls NewsAPI every 5 minutes by default.
- The Streamlit app reads from Neon via `NEON_CONNECTION_STRING`.
- The local Postgres defaults match `docker-compose.yml`: database `newsdb`, user `newsuser`, password `newspassword`.
- `.env` is intentionally ignored by Git.

## Author

**Atharva Parab**  
Data Engineering Project  
athparab2102@gmail.com
