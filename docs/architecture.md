# Architecture & Design Notes

## 1. Requirements

### Functional
- Track orders end-to-end: cart → checkout → payment → fulfillment → return.
- Track user behavior: product views, searches, wishlist adds, cart adds.
- Support daily GMV, category-level revenue, conversion funnel, cohort
  retention, and inventory reporting.
- Support SCD (slowly changing dimensions) for customer tier/address changes.

### Non-functional
- **Volume (rough estimate for a mid-size platform):**
  - ~500K orders/day, ~2M order line items/day
  - ~50M clickstream events/day (page views, clicks, searches)
  - ~5M active customers, ~2M SKUs
- **Freshness:** transactional facts within 1 hour of source change (batch
  micro-batches every 15–60 min); clickstream near-real-time (< 5 min lag).
- **Reprocessability:** any Silver/Gold table must be rebuildable from Bronze.
- **Data quality:** referential integrity between fact and dimension tables,
  no duplicate order_id, null-checks on required fields.

## 2. Data Flow

1. **OLTP → Bronze (batch, every 30 min):** Airflow triggers a JDBC extract
   (or CDC via Debezium in production) of new/updated rows from `orders`,
   `order_items`, `users`, `products`, `payments`, `inventory`. Landed as
   Parquet in `s3://lake/bronze/<table>/ingestion_date=YYYY-MM-DD/`.
2. **App/Web → Kafka → Silver (streaming):** Client SDKs emit events
   (`page_view`, `search`, `add_to_cart`, `wishlist_add`, `checkout_step`)
   to a Kafka topic `clickstream.raw`. Spark Structured Streaming reads the
   topic, validates schema, deduplicates by `event_id`, and writes
   micro-batches to `silver.clickstream_events`.
3. **Bronze → Silver (Spark batch):** Type casting, null-handling,
   deduplication on natural keys, PII masking (email/phone hashed), and
   business rule validation (e.g., `order_total = sum(line_items)`).
4. **Silver → Gold (dbt):** Dimensional modeling — build `dim_*` and
   `fact_*` tables, apply SCD2 logic on `dim_customer`, compute derived
   metrics (e.g., `is_first_order`, `days_since_last_order`).
5. **Gold → Warehouse/BI:** Load into Snowflake/BigQuery; BI tools query
   Gold directly or through a semantic layer.

## 3. Entity-Relationship Diagram (Star Schema)

```mermaid
erDiagram
    DIM_CUSTOMER ||--o{ FACT_ORDERS : places
    DIM_DATE ||--o{ FACT_ORDERS : "order_date"
    DIM_CHANNEL ||--o{ FACT_ORDERS : "acquired via"
    DIM_PAYMENT_METHOD ||--o{ FACT_ORDERS : "paid via"
    FACT_ORDERS ||--o{ FACT_ORDER_ITEMS : contains
    DIM_PRODUCT ||--o{ FACT_ORDER_ITEMS : "line item"
    DIM_CUSTOMER ||--o{ FACT_CLICKSTREAM_EVENTS : generates
    DIM_PRODUCT ||--o{ FACT_CLICKSTREAM_EVENTS : "viewed/clicked"
    FACT_ORDERS ||--o{ FACT_RETURNS : "may have"

    DIM_CUSTOMER {
        bigint customer_sk PK
        string customer_id
        string full_name
        string email_hash
        string city
        string tier
        date effective_from
        date effective_to
        boolean is_current
    }
    DIM_PRODUCT {
        bigint product_sk PK
        string sku
        string product_name
        string category
        string sub_category
        string brand
        decimal mrp
    }
    DIM_DATE {
        int date_sk PK
        date full_date
        int day_of_week
        int month
        int quarter
        boolean is_sale_day
    }
    FACT_ORDERS {
        bigint order_sk PK
        string order_id
        bigint customer_sk FK
        int date_sk FK
        bigint channel_sk FK
        bigint payment_sk FK
        decimal order_total
        string order_status
        boolean is_first_order
    }
    FACT_ORDER_ITEMS {
        bigint order_item_sk PK
        bigint order_sk FK
        bigint product_sk FK
        int quantity
        decimal unit_price
        decimal discount
    }
    FACT_CLICKSTREAM_EVENTS {
        bigint event_sk PK
        string event_id
        bigint customer_sk FK
        bigint product_sk FK
        string event_type
        timestamp event_ts
        string session_id
    }
```

## 4. Grain Definitions

| Table | Grain |
|---|---|
| `fact_orders` | one row per order |
| `fact_order_items` | one row per product per order |
| `fact_clickstream_events` | one row per event |
| `fact_returns` | one row per returned line item |
| `dim_customer` | one row per customer per SCD2 version |

## 5. Handling Slowly Changing Dimensions

`dim_customer` uses **SCD Type 2**: when a customer's address or tier
changes, the existing row is closed (`effective_to`, `is_current = false`)
and a new row is inserted. `fact_orders.customer_sk` always points to the
version of the customer that was current *at order time*, so historical
reporting (e.g., "revenue from Gold-tier customers in March") stays accurate
even after a customer's tier later changes.

## 6. Data Quality Checks (run post-dbt, pre-publish)

- `fact_orders.order_id` uniqueness
- `sum(fact_order_items.line_total) == fact_orders.order_total` (within
  rounding tolerance)
- No orphan `product_sk` / `customer_sk` in fact tables (referential
  integrity against dimensions)
- `event_ts` not in the future, not null
- Row-count anomaly detection vs. 7-day trailing average (catch pipeline
  failures/partial loads)

## 7. Scaling Considerations

- **Clickstream is the bottleneck** (50M+ events/day) — partition Kafka
  topic by `customer_id` hash for even load; Spark Streaming trigger
  interval tuned to 1–2 min micro-batches.
- **Bronze is immutable & partitioned by ingestion date** so Silver/Gold can
  always be fully reprocessed if a transformation bug is found.
- **Sale-day (e.g., Big Billion Days style) traffic spikes** to 5-10x normal
  — autoscale Spark executors and Kafka consumer group; pre-warm dashboards.

## 8. Failure Handling & Idempotency

- All loads use `MERGE`/upsert on natural key, so replaying a day's batch
  never creates duplicates.
- Airflow DAG tasks are idempotent and safe to re-run (`catchup` off,
  `depends_on_past=False` except for SCD2 build step).
- Dead-letter queue for malformed Kafka events (schema validation failures)
  so bad events don't block the stream.
