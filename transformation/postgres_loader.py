import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, to_date

load_dotenv()

R2_ACCESS_KEY = os.getenv("R2_ACCESS_KEY_ID")
R2_SECRET_KEY = os.getenv("R2_SECRET_ACCESS_KEY")
R2_ENDPOINT = os.getenv("R2_ENDPOINT")
R2_BUCKET = os.getenv("R2_BUCKET")

PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = os.getenv("POSTGRES_PORT", "5433")
PG_DB = os.getenv("POSTGRES_DB", "newsdb")
PG_USER = os.getenv("POSTGRES_USER", "newsuser")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "newspassword")

JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
JDBC_PROPS = {
    "user": PG_USER,
    "password": PG_PASSWORD,
    "driver": "org.postgresql.Driver",
}

REPO_ROOT = Path(__file__).resolve().parents[1]
JAR_DIR = Path(os.getenv("SPARK_JARS_DIR", REPO_ROOT / "infra" / "jars"))
JAR_PATH = os.getenv("SPARK_JARS", ",".join(str(path) for path in JAR_DIR.glob("*.jar")))


def build_spark_session():
    return (
        SparkSession.builder
        .appName("GoldToPostgres")
        .config("spark.jars", JAR_PATH)
        .config("spark.hadoop.fs.s3a.access.key", R2_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", R2_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.endpoint", R2_ENDPOINT)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "true")
        .master("local[*]")
        .getOrCreate()
    )


def write_table(dataframe, table_name, mode="overwrite"):
    print(f"Writing {dataframe.count()} rows to {table_name} [{mode}]")
    dataframe.write.jdbc(url=JDBC_URL, table=table_name, mode=mode, properties=JDBC_PROPS)
    print(f"{table_name} done")


def run_postgres_load_job():
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    gold_path = f"s3a://{R2_BUCKET}/news-pipeline/gold/"
    print(f"Reading gold layer from: {gold_path}")

    df = spark.read.parquet(gold_path)
    df.printSchema()
    print(f"Total gold records: {df.count()}")

    write_table(df, "raw_gold_articles")

    daily = (
        df.withColumn("publish_date", to_date(col("published_at")))
        .groupBy("publish_date", "category")
        .agg(
            count("*").alias("article_count"),
            avg("sentiment_score").alias("avg_sentiment_score"),
        )
    )
    write_table(daily, "stg_daily_sentiment")

    print("All tables loaded into PostgreSQL successfully.")
    spark.stop()


if __name__ == "__main__":
    run_postgres_load_job()
