-- ============================================================
-- E-Commerce Data Warehouse — Dimensional (Star) Schema
-- Gold layer DDL. Target: Snowflake / BigQuery / Redshift (ANSI SQL, minor
-- dialect tweaks may be needed e.g. IDENTITY vs AUTO_INCREMENT).
-- ============================================================

-- ---------- DIMENSIONS ----------

CREATE TABLE dim_date (
    date_sk        INT PRIMARY KEY,          -- YYYYMMDD
    full_date      DATE NOT NULL,
    day_of_week    SMALLINT NOT NULL,
    day_name       VARCHAR(10) NOT NULL,
    month          SMALLINT NOT NULL,
    month_name     VARCHAR(10) NOT NULL,
    quarter        SMALLINT NOT NULL,
    year           SMALLINT NOT NULL,
    is_weekend     BOOLEAN NOT NULL,
    is_sale_day    BOOLEAN NOT NULL DEFAULT FALSE   -- flash sale / festive sale flag
);

CREATE TABLE dim_customer (
    customer_sk     BIGINT IDENTITY PRIMARY KEY,
    customer_id     VARCHAR(64) NOT NULL,      -- natural key from OLTP
    full_name       VARCHAR(200),
    email_hash      VARCHAR(128),               -- PII masked
    phone_hash      VARCHAR(128),               -- PII masked
    gender          VARCHAR(20),
    city            VARCHAR(100),
    state           VARCHAR(100),
    tier            VARCHAR(20),                -- e.g. Silver/Gold/Platinum loyalty tier
    signup_channel  VARCHAR(50),
    effective_from  DATE NOT NULL,
    effective_to    DATE,
    is_current      BOOLEAN NOT NULL DEFAULT TRUE   -- SCD Type 2
);

CREATE TABLE dim_product (
    product_sk      BIGINT IDENTITY PRIMARY KEY,
    sku             VARCHAR(64) NOT NULL,
    product_name    VARCHAR(300),
    category        VARCHAR(100),               -- e.g. Makeup, Skincare, Apparel
    sub_category    VARCHAR(100),                -- e.g. Lipstick, Serum, Kurta
    brand           VARCHAR(150),
    mrp             DECIMAL(10,2),
    is_active       BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE dim_channel (
    channel_sk      BIGINT IDENTITY PRIMARY KEY,
    channel_name    VARCHAR(50) NOT NULL,       -- App, Web, Mobile-Web
    platform        VARCHAR(50),                -- iOS, Android, Desktop
    utm_source      VARCHAR(100)
);

CREATE TABLE dim_payment_method (
    payment_sk      BIGINT IDENTITY PRIMARY KEY,
    method_type     VARCHAR(50) NOT NULL,       -- UPI, Card, COD, Wallet
    provider        VARCHAR(100)                -- Razorpay, Paytm, etc.
);

CREATE TABLE dim_location (
    location_sk     BIGINT IDENTITY PRIMARY KEY,
    pincode         VARCHAR(10),
    city            VARCHAR(100),
    state           VARCHAR(100),
    zone            VARCHAR(50)                  -- North/South/East/West for logistics
);

-- ---------- FACTS ----------

CREATE TABLE fact_orders (
    order_sk         BIGINT IDENTITY PRIMARY KEY,
    order_id         VARCHAR(64) NOT NULL,       -- natural key, unique
    customer_sk      BIGINT NOT NULL REFERENCES dim_customer(customer_sk),
    date_sk          INT NOT NULL REFERENCES dim_date(date_sk),
    channel_sk       BIGINT REFERENCES dim_channel(channel_sk),
    payment_sk       BIGINT REFERENCES dim_payment_method(payment_sk),
    delivery_location_sk BIGINT REFERENCES dim_location(location_sk),
    order_total      DECIMAL(12,2) NOT NULL,
    discount_total   DECIMAL(12,2) DEFAULT 0,
    shipping_fee     DECIMAL(10,2) DEFAULT 0,
    order_status     VARCHAR(30) NOT NULL,       -- Placed/Shipped/Delivered/Cancelled
    is_first_order   BOOLEAN,
    ingestion_ts     TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE fact_order_items (
    order_item_sk    BIGINT IDENTITY PRIMARY KEY,
    order_sk         BIGINT NOT NULL REFERENCES fact_orders(order_sk),
    product_sk       BIGINT NOT NULL REFERENCES dim_product(product_sk),
    quantity         INT NOT NULL,
    unit_price       DECIMAL(10,2) NOT NULL,
    discount         DECIMAL(10,2) DEFAULT 0,
    line_total       DECIMAL(12,2) NOT NULL       -- (unit_price * quantity) - discount
);

CREATE TABLE fact_returns (
    return_sk        BIGINT IDENTITY PRIMARY KEY,
    order_item_sk    BIGINT NOT NULL REFERENCES fact_order_items(order_item_sk),
    return_date_sk   INT NOT NULL REFERENCES dim_date(date_sk),
    return_reason    VARCHAR(200),
    refund_amount    DECIMAL(10,2)
);

CREATE TABLE fact_clickstream_events (
    event_sk         BIGINT IDENTITY PRIMARY KEY,
    event_id         VARCHAR(64) NOT NULL,       -- dedup key
    customer_sk      BIGINT REFERENCES dim_customer(customer_sk),  -- nullable for anonymous
    product_sk       BIGINT REFERENCES dim_product(product_sk),    -- nullable for non-product events
    channel_sk       BIGINT REFERENCES dim_channel(channel_sk),
    session_id       VARCHAR(64) NOT NULL,
    event_type       VARCHAR(50) NOT NULL,       -- page_view, search, add_to_cart, wishlist_add, checkout_step
    event_ts         TIMESTAMP NOT NULL,
    search_term      VARCHAR(300)
);

-- ---------- INDEXES (warehouse-dependent; example for Redshift-like engines) ----------
-- CREATE INDEX idx_fact_orders_customer ON fact_orders(customer_sk);
-- CREATE INDEX idx_fact_orders_date ON fact_orders(date_sk);
-- CREATE INDEX idx_clickstream_session ON fact_clickstream_events(session_id);

-- ---------- DATA QUALITY CHECKS (examples, run in CI / post-dbt) ----------
-- 1. Uniqueness
-- SELECT order_id, COUNT(*) FROM fact_orders GROUP BY order_id HAVING COUNT(*) > 1;

-- 2. Referential integrity: order_items must map to a valid order
-- SELECT oi.* FROM fact_order_items oi
-- LEFT JOIN fact_orders o ON oi.order_sk = o.order_sk
-- WHERE o.order_sk IS NULL;

-- 3. Order total reconciliation
-- SELECT o.order_id, o.order_total, SUM(oi.line_total) AS computed_total
-- FROM fact_orders o
-- JOIN fact_order_items oi ON o.order_sk = oi.order_sk
-- GROUP BY o.order_id, o.order_total
-- HAVING ABS(o.order_total - SUM(oi.line_total) - o.shipping_fee) > 1;
