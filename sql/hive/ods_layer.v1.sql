-- v1 ODS layer DDL for standardized source details.
-- ODS is rebuildable from raw and keeps canonical names/types before DWD alignment.

CREATE DATABASE IF NOT EXISTS ods;

CREATE EXTERNAL TABLE IF NOT EXISTS ods.stock_daily (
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
  source_ingest_date DATE,
  source_ingest_batch_id STRING,
  raw_payload_hash STRING,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (trade_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/ods/stock_daily';

CREATE EXTERNAL TABLE IF NOT EXISTS ods.index_daily (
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
  source_ingest_date DATE,
  source_ingest_batch_id STRING,
  raw_payload_hash STRING,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (trade_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/ods/index_daily';

CREATE EXTERNAL TABLE IF NOT EXISTS ods.adjust_factor (
  instrument STRING,
  source_symbol STRING,
  adj_factor DECIMAL(24,10),
  source_system STRING,
  source_endpoint STRING,
  source_ingest_date DATE,
  source_ingest_batch_id STRING,
  raw_payload_hash STRING,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (trade_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/ods/adjust_factor';

CREATE EXTERNAL TABLE IF NOT EXISTS ods.trading_status (
  instrument STRING,
  source_symbol STRING,
  is_st BOOLEAN,
  is_suspended BOOLEAN,
  suspension_reason STRING,
  listing_date DATE,
  delisting_date DATE,
  source_system STRING,
  source_endpoint STRING,
  source_ingest_date DATE,
  source_ingest_batch_id STRING,
  raw_payload_hash STRING,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (trade_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/ods/trading_status';

CREATE EXTERNAL TABLE IF NOT EXISTS ods.trading_calendar (
  calendar_date DATE,
  `exchange` STRING,
  is_trading_day BOOLEAN,
  previous_trade_date DATE,
  next_trade_date DATE,
  source_system STRING,
  source_endpoint STRING,
  source_ingest_date DATE,
  source_ingest_batch_id STRING,
  raw_payload_hash STRING,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (ingest_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/ods/trading_calendar';

CREATE EXTERNAL TABLE IF NOT EXISTS ods.financials (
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
  source_ingest_date DATE,
  source_ingest_batch_id STRING,
  raw_payload_hash STRING,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (ingest_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/ods/financials';

CREATE EXTERNAL TABLE IF NOT EXISTS ods.dividend (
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
  source_ingest_date DATE,
  source_ingest_batch_id STRING,
  raw_payload_hash STRING,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (ingest_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/ods/dividend';

CREATE EXTERNAL TABLE IF NOT EXISTS ods.industry (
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
  source_ingest_date DATE,
  source_ingest_batch_id STRING,
  raw_payload_hash STRING,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (ingest_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/ods/industry';
