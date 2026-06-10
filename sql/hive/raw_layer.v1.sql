-- v1 raw layer DDL for immutable source snapshots.
-- Raw tables are append-only and partitioned by ingest_date.
-- Cleaning, dedupe, alignment, and derivation must happen downstream.

CREATE DATABASE IF NOT EXISTS raw;
CREATE DATABASE IF NOT EXISTS ods;
CREATE DATABASE IF NOT EXISTS dwd;
CREATE DATABASE IF NOT EXISTS dws;
CREATE DATABASE IF NOT EXISTS ads;

CREATE EXTERNAL TABLE IF NOT EXISTS raw.stock_daily (
  trade_date DATE,
  instrument STRING,
  source_symbol STRING,
  open DECIMAL(18,6),
  high DECIMAL(18,6),
  low DECIMAL(18,6),
  close DECIMAL(18,6),
  pre_close DECIMAL(18,6),
  volume DECIMAL(24,6),
  amount DECIMAL(24,6),
  source_system STRING,
  source_endpoint STRING,
  ingest_batch_id STRING,
  ingest_ts TIMESTAMP,
  raw_payload_hash STRING
)
PARTITIONED BY (ingest_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/raw/stock_daily';

CREATE EXTERNAL TABLE IF NOT EXISTS raw.index_daily (
  trade_date DATE,
  index_code STRING,
  source_symbol STRING,
  open DECIMAL(18,6),
  high DECIMAL(18,6),
  low DECIMAL(18,6),
  close DECIMAL(18,6),
  pre_close DECIMAL(18,6),
  volume DECIMAL(24,6),
  amount DECIMAL(24,6),
  source_system STRING,
  source_endpoint STRING,
  ingest_batch_id STRING,
  ingest_ts TIMESTAMP,
  raw_payload_hash STRING
)
PARTITIONED BY (ingest_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/raw/index_daily';

CREATE EXTERNAL TABLE IF NOT EXISTS raw.adjust_factor (
  trade_date DATE,
  instrument STRING,
  source_symbol STRING,
  adj_factor DECIMAL(24,10),
  source_system STRING,
  source_endpoint STRING,
  ingest_batch_id STRING,
  ingest_ts TIMESTAMP,
  raw_payload_hash STRING
)
PARTITIONED BY (ingest_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/raw/adjust_factor';

CREATE EXTERNAL TABLE IF NOT EXISTS raw.trading_status (
  trade_date DATE,
  instrument STRING,
  source_symbol STRING,
  is_st BOOLEAN,
  is_suspended BOOLEAN,
  suspension_reason STRING,
  listing_date DATE,
  delisting_date DATE,
  source_system STRING,
  source_endpoint STRING,
  ingest_batch_id STRING,
  ingest_ts TIMESTAMP,
  raw_payload_hash STRING
)
PARTITIONED BY (ingest_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/raw/trading_status';

CREATE EXTERNAL TABLE IF NOT EXISTS raw.trading_calendar (
  calendar_date DATE,
  `exchange` STRING,
  is_trading_day BOOLEAN,
  previous_trade_date DATE,
  next_trade_date DATE,
  source_system STRING,
  source_endpoint STRING,
  ingest_batch_id STRING,
  ingest_ts TIMESTAMP,
  raw_payload_hash STRING
)
PARTITIONED BY (ingest_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/raw/trading_calendar';

CREATE EXTERNAL TABLE IF NOT EXISTS raw.financials (
  instrument STRING,
  source_symbol STRING,
  report_period DATE,
  statement_type STRING,
  announcement_date DATE,
  fiscal_year INT,
  fiscal_quarter INT,
  metric_name STRING,
  metric_value DECIMAL(28,8),
  currency STRING,
  source_system STRING,
  source_endpoint STRING,
  ingest_batch_id STRING,
  ingest_ts TIMESTAMP,
  raw_payload_hash STRING
)
PARTITIONED BY (ingest_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/raw/financials';

CREATE EXTERNAL TABLE IF NOT EXISTS raw.dividend (
  instrument STRING,
  source_symbol STRING,
  plan_id STRING,
  announcement_date DATE,
  record_date DATE,
  ex_dividend_date DATE,
  payment_date DATE,
  dividend_cash DECIMAL(28,8),
  bonus_share_ratio DECIMAL(28,8),
  transfer_share_ratio DECIMAL(28,8),
  source_system STRING,
  source_endpoint STRING,
  ingest_batch_id STRING,
  ingest_ts TIMESTAMP,
  raw_payload_hash STRING
)
PARTITIONED BY (ingest_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/raw/dividend';

CREATE EXTERNAL TABLE IF NOT EXISTS raw.industry (
  instrument STRING,
  source_symbol STRING,
  industry_standard STRING,
  industry_level STRING,
  industry_code STRING,
  industry_name STRING,
  effective_date DATE,
  announcement_date DATE,
  source_system STRING,
  source_endpoint STRING,
  ingest_batch_id STRING,
  ingest_ts TIMESTAMP,
  raw_payload_hash STRING
)
PARTITIONED BY (ingest_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/raw/industry';
