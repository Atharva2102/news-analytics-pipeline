import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import create_engine, text


st.set_page_config(
    page_title="News Pipeline Analytics",
    page_icon=":newspaper:",
    layout="wide",
)


@st.cache_resource
def get_engine():
    from dotenv import load_dotenv

    load_dotenv()
    conn_str = os.getenv("NEON_CONNECTION_STRING") or os.getenv("DATABASE_URL")

    secrets_paths = [
        Path(".streamlit/secrets.toml"),
        Path("dashboard/.streamlit/secrets.toml"),
        Path.home() / ".streamlit" / "secrets.toml",
    ]
    if not conn_str and any(path.exists() for path in secrets_paths):
        conn_str = st.secrets.get("NEON_CONNECTION_STRING")

    if not conn_str:
        pg_user = os.getenv("POSTGRES_USER", "newsuser")
        pg_password = os.getenv("POSTGRES_PASSWORD", "newspassword")
        pg_host = os.getenv("POSTGRES_HOST", "localhost")
        pg_port = os.getenv("POSTGRES_PORT", "5433")
        pg_db = os.getenv("POSTGRES_DB", "newsdb")
        conn_str = f"postgresql://{pg_user}:{pg_password}@{pg_host}:{pg_port}/{pg_db}"

    return create_engine(conn_str)


@st.cache_data(ttl=300)
def load_table(query):
    engine = get_engine()
    with engine.connect() as conn:
        result = conn.execute(text(query))
        return pd.DataFrame(result.fetchall(), columns=result.keys())


def load_data():
    facts = load_table("SELECT * FROM analytics.fact_articles")
    trends = load_table("SELECT * FROM analytics.agg_daily_trends")
    sources = load_table("SELECT * FROM analytics.dim_sources")

    facts["sentiment_score"] = pd.to_numeric(facts["sentiment_score"], errors="coerce")
    trends["avg_sentiment_score"] = pd.to_numeric(trends["avg_sentiment_score"], errors="coerce")
    sources["total_articles"] = pd.to_numeric(sources["total_articles"], errors="coerce")

    return facts, trends, sources


def load_sample_data():
    records = [
        {
            "title": f"{category.title()} headline {idx + 1}",
            "category": category,
            "sentiment_label": sentiment,
            "sentiment_score": score,
            "publish_date": publish_date.date(),
            "source_name": source,
        }
        for idx, (category, source, sentiment, score, publish_date) in enumerate(
            zip(
                ["technology", "business", "science", "health", "entertainment"] * 8,
                ["Reuters", "AP News", "BBC", "The Verge", "NPR", "CNBC", "Axios", "Wired"] * 5,
                ["POSITIVE", "NEGATIVE", "NEUTRAL", "POSITIVE", "NEUTRAL"] * 8,
                [0.91, 0.18, 0.52, 0.84, 0.49, 0.73, 0.27, 0.61] * 5,
                pd.date_range(end=pd.Timestamp.today().normalize(), periods=40, freq="D"),
            )
        )
    ]
    facts = pd.DataFrame(records)
    trends = (
        facts.groupby(["publish_date", "category"], as_index=False)
        .agg(
            article_count=("title", "count"),
            avg_sentiment_score=("sentiment_score", "mean"),
        )
    )
    sources = (
        facts.groupby("source_name", as_index=False)
        .agg(total_articles=("title", "count"))
    )
    return facts, trends, sources


try:
    facts, trends, sources = load_data()
    data_source_error = None
except Exception as exc:
    facts, trends, sources = load_sample_data()
    data_source_error = str(exc)


st.title("Real-Time News Analytics Pipeline")
st.markdown("Dashboard powered by NewsAPI -> Kafka -> Spark -> dbt -> Postgres")
if data_source_error:
    st.warning("Showing demo data because the database connection is not ready.")
    with st.expander("Database error"):
        st.code(data_source_error)
st.divider()

col1, col2, col3, col4 = st.columns(4)
col1.metric("Total Articles", len(facts))
col2.metric("Categories", facts["category"].nunique())
col3.metric("Sources", facts["source_name"].nunique())
col4.metric("Avg Sentiment", f"{facts['sentiment_score'].mean():.3f}")

st.divider()

col1, col2 = st.columns(2)

with col1:
    st.subheader("Sentiment Distribution")
    sent_counts = facts["sentiment_label"].value_counts().reset_index()
    sent_counts.columns = ["sentiment", "count"]
    fig = px.pie(
        sent_counts,
        values="count",
        names="sentiment",
        color="sentiment",
        color_discrete_map={
            "POSITIVE": "#2ecc71",
            "NEGATIVE": "#e74c3c",
            "NEUTRAL": "#3498db",
        },
    )
    st.plotly_chart(fig, use_container_width=True)

with col2:
    st.subheader("Articles by Category")
    cat_counts = (
        facts.groupby("category", as_index=False)
        .size()
        .rename(columns={"size": "article_count"})
        .sort_values("article_count", ascending=False)
    )
    fig = go.Figure(
        data=[
            go.Bar(
                x=cat_counts["category"],
                y=cat_counts["article_count"],
                marker_color=["#2ecc71", "#3498db", "#f1c40f", "#e67e22", "#9b59b6"],
                text=cat_counts["article_count"],
                textposition="outside",
            )
        ]
    )
    fig.update_layout(
        xaxis_title="category",
        yaxis_title="article count",
        yaxis=dict(rangemode="tozero"),
        showlegend=False,
        margin=dict(l=20, r=20, t=20, b=20),
    )
    st.plotly_chart(fig, use_container_width=True)

col1, col2 = st.columns(2)

with col1:
    st.subheader("Daily Sentiment Trend")
    fig = px.line(
        trends.sort_values("publish_date"),
        x="publish_date",
        y="avg_sentiment_score",
        color="category",
        markers=True,
        color_discrete_sequence=px.colors.qualitative.Set1,
    )
    fig.update_layout(yaxis_title="Avg Sentiment Score")
    st.plotly_chart(fig, use_container_width=True)

with col2:
    st.subheader("Top News Sources")
    top_sources = sources.sort_values("total_articles", ascending=False).head(15)
    fig = px.bar(
        top_sources,
        x="total_articles",
        y="source_name",
        orientation="h",
        color="total_articles",
        color_continuous_scale="Blues",
    )
    fig.update_layout(yaxis_title="", showlegend=False)
    st.plotly_chart(fig, use_container_width=True)

st.divider()
st.subheader("Article Explorer")

col1, col2 = st.columns(2)
with col1:
    category_filter = st.multiselect(
        "Filter by Category",
        options=facts["category"].unique(),
        default=facts["category"].unique(),
    )
with col2:
    sentiment_filter = st.multiselect(
        "Filter by Sentiment",
        options=facts["sentiment_label"].unique(),
        default=facts["sentiment_label"].unique(),
    )

filtered = facts[
    (facts["category"].isin(category_filter))
    & (facts["sentiment_label"].isin(sentiment_filter))
]

st.dataframe(
    filtered[
        ["title", "category", "sentiment_label", "sentiment_score", "publish_date", "source_name"]
    ]
    .sort_values("publish_date", ascending=False)
    .reset_index(drop=True),
    use_container_width=True,
    height=400,
)

st.caption(f"Showing {len(filtered)} of {len(facts)} articles")
