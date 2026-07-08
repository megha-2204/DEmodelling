# E-Commerce Data Engineering Platform (Nykaa/Myntra-style)

End-to-end data engineering system design for a fashion/beauty e-commerce
platform. Covers batch ingestion of transactional data (orders, users,
products, payments), real-time ingestion of clickstream/behavioral events,
a layered data lake (medallion architecture), a dimensional warehouse model,
and orchestration with Airflow.

This project was built as a portfolio piece to demonstrate data modeling,
pipeline orchestration, and system design skills for Data Engineer roles.

## 1. Problem Statement

Design a data platform for an e-commerce company (think Nykaa / Myntra) that:

- Ingests **transactional data** from an OLTP backend: users, products,
  orders, order items, payments, returns, inventory.
- Ingests **clickstream/event data** from web & app (page views, add-to-cart,
  wishlist, search, checkout funnel) at high volume, near real-time.
- Produces a **conformed dimensional model** that Product, Marketing, and
  Finance can query for things like GMV, conversion rate, cart abandonment,
  repeat purchase rate, category performance, and inventory turnover.
- Is **incrementally loadable**, auditable, and reprocessable (idempotent).

## 2. High-Level Architecture

```mermaid
flowchart LR
    subgraph Sources
        OLTP[(OLTP DB\nUsers/Orders/Products)]
        APP[Web & App SDK\nClickstream Events]
        PAY[Payment Gateway\nWebhooks]
    end

    subgraph Ingestion
        CDC[CDC / Batch Extract\nAirflow + JDBC]
        KAFKA[Kafka\nclickstream topic]
    end

    subgraph Lake["Data Lake (S3) - Medallion"]
        BRONZE[(Bronze\nraw, immutable)]
        SILVER[(Silver\ncleaned, deduped, typed)]
        GOLD[(Gold\ndimensional star schema)]
    end

    subgraph Processing
        SPARKBATCH[Spark Batch Jobs]
        SPARKSTREAM[Spark Structured Streaming]
        DBT[dbt\nSQL transformations]
    end

    subgraph Serving
        WH[(Warehouse\nSnowflake / BigQuery / Redshift)]
        BI[BI Tools\nLooker / Metabase]
        ML[Feature Store\nRecommendations]
    end

    OLTP --> CDC --> BRONZE
    PAY --> CDC
    APP --> KAFKA --> SPARKSTREAM --> SILVER
    BRONZE --> SPARKBATCH --> SILVER
    SILVER --> DBT --> GOLD
    GOLD --> WH --> BI
    GOLD --> ML

    ORCH[Airflow Orchestrator] -.triggers.-> CDC
    ORCH -.triggers.-> SPARKBATCH
    ORCH -.triggers.-> DBT
```

**Layers**

| Layer | Purpose | Format |
|---|---|---|
| Bronze | Raw landing zone, append-only, source-of-truth copy | Parquet, partitioned by `ingestion_date` |
| Silver | Cleaned, deduplicated, schema-enforced, PII-masked | Parquet/Delta |
| Gold | Business-conformed star schema, ready for BI | Delta / warehouse tables |

## 3. Repo Structure

```
DEmodelling/
├── README.md
├── docs/
│   └── architecture.md          # detailed design notes & trade-offs
├── sql/
│   └── schema.sql                # dimensional model DDL (star schema)
├── data_generation/
│   └── generate_mock_data.py     # synthetic OLTP + clickstream data
├── etl/
│   ├── airflow_dags/
│   │   └── ecommerce_pipeline_dag.py
│   └── spark_jobs/
│       ├── transform_orders.py
│       └── transform_clickstream.py
├── streaming/
│   ├── clickstream_producer.py   # simulated Kafka producer
│   └── clickstream_consumer_spark.py
├── dbt_models/
│   ├── staging/
│   └── marts/
└── requirements.txt
```

## 4. Data Model (Star Schema)

- **Fact tables:** `fact_orders`, `fact_order_items`, `fact_clickstream_events`, `fact_returns`
- **Dimension tables:** `dim_customer` (SCD Type 2), `dim_product`, `dim_date`, `dim_channel`, `dim_payment_method`, `dim_location`

See [`sql/schema.sql`](sql/schema.sql) for full DDL and [`docs/architecture.md`](docs/architecture.md) for the ERD and grain definitions.

## 5. Orchestration

Airflow DAG (`etl/airflow_dags/ecommerce_pipeline_dag.py`) runs daily:

1. Extract incremental OLTP changes → Bronze
2. Spark batch job cleans/validates → Silver
3. dbt run/test → Gold star schema
4. Data quality checks (row counts, null checks, referential integrity)
5. Notify on failure (Slack/email)

Clickstream is handled separately as a continuous Spark Structured Streaming
job consuming from Kafka, writing micro-batches into Silver.

## 6. Tech Stack

Airflow · Apache Spark (batch + structured streaming) · Kafka · dbt ·
S3 (data lake) · Snowflake/BigQuery/Redshift (warehouse) · Python · SQL

## 7. How to Run Locally (simulation)

```bash
pip install -r requirements.txt
python data_generation/generate_mock_data.py        # generates data/*.csv
python streaming/clickstream_producer.py             # simulates events
spark-submit etl/spark_jobs/transform_orders.py
spark-submit etl/spark_jobs/transform_clickstream.py
```

## 8. Key Design Decisions

- **Medallion architecture** for reprocessability — bad Silver/Gold data can
  always be rebuilt from immutable Bronze.
- **SCD Type 2 on `dim_customer`** to track address/tier changes over time
  without losing historical order attribution.
- **Idempotent upserts** (merge on natural key + `ingestion_date`) so daily
  reruns don't duplicate data.
- **Separate batch vs streaming paths** since clickstream volume (~millions
  of events/day) needs a different scaling profile than OLTP tables.
