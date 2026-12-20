-- 1. Bronze Streaming Table ingesting JSON files via Auto Loader (read_files)
CREATE OR REFRESH STREAMING TABLE sdp_bronze_orders
AS
SELECT
  *,
  current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '/Volumes/workspace/shopflow/landing/orders/',
  format => 'json',
  inferColumnTypes => true
);

-- 2. Silver Streaming Table with all 3 Expectation behaviors:
--    - Omitted ON VIOLATION = WARN (keeps row, logs metric)
--    - ON VIOLATION DROP ROW = drops invalid row, logs count
CREATE OR REFRESH STREAMING TABLE sdp_silver_orders_valid (
  CONSTRAINT known_channel EXPECT (upper(trim(channel)) IN ('WEB', 'MOBILE', 'STORE')),
  CONSTRAINT valid_customer EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_status EXPECT (upper(trim(status)) IN ('COMPLETED', 'SHIPPED', 'PENDING', 'CANCELLED')) ON VIOLATION DROP ROW,
  CONSTRAINT positive_items EXPECT (NOT exists(items, i -> i.qty <= 0 OR i.unit_price <= 0)) ON VIOLATION DROP ROW
)
AS
SELECT
  order_id,
  customer_id,
  upper(trim(channel)) AS channel,
  upper(trim(status)) AS status,
  promo_code,
  shipping_tier,
  items,
  updated_at
FROM STREAM(sdp_bronze_orders);

-- 3. Gold Streaming Table (append-only, processes each new completed order once)
CREATE OR REFRESH STREAMING TABLE sdp_gold_completed_orders_st
AS
SELECT
  order_id,
  customer_id,
  channel,
  promo_code,
  shipping_tier,
  updated_at
FROM STREAM(sdp_silver_orders_valid)
WHERE status = 'COMPLETED';

-- 4. Optional Gold Materialized View (no SCHEDULE needed here — the pipeline/Job triggers it)
CREATE OR REFRESH MATERIALIZED VIEW sdp_gold_daily_revenue_mv
AS
SELECT
  CAST(updated_at AS DATE) AS order_date,
  channel,
  COUNT(DISTINCT order_id) AS orders
FROM sdp_silver_orders_valid
WHERE status <> 'CANCELLED'
GROUP BY CAST(updated_at AS DATE), channel;