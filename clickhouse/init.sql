CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.events
(
  ts DateTime64(3),
  event_type String,
  user_id UInt32,
  session_id String,
  product_id UInt32,
  price Float64,
  country String,
  device String,
  utm_source String,
  latency_ms UInt16,
  status_code UInt16,
  raw String
)
ENGINE = MergeTree
ORDER BY (ts, event_type);
