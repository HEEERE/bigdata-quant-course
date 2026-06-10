-- v1 canonical layer DDL for Spark-produced, Hive-queryable datasets.
-- These tables are rebuildable from raw/ods and must use canonical keys.

CREATE DATABASE IF NOT EXISTS dwd;
CREATE DATABASE IF NOT EXISTS dws;
CREATE DATABASE IF NOT EXISTS ads;

CREATE EXTERNAL TABLE IF NOT EXISTS dwd.trade_calendar (
  calendar_date DATE,
  `exchange` STRING,
  is_trading_day BOOLEAN,
  previous_trade_date DATE,
  next_trade_date DATE,
  source_system STRING,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
STORED AS PARQUET
LOCATION '/quant/v1/dwd/trade_calendar';

CREATE EXTERNAL TABLE IF NOT EXISTS dwd.stock_daily_clean (
  instrument STRING,
  open DECIMAL(18,6),
  high DECIMAL(18,6),
  low DECIMAL(18,6),
  close DECIMAL(18,6),
  pre_close DECIMAL(18,6),
  volume DECIMAL(24,6),
  amount DECIMAL(24,6),
  adj_factor DECIMAL(24,10),
  open_fwd_adj DECIMAL(18,6),
  high_fwd_adj DECIMAL(18,6),
  low_fwd_adj DECIMAL(18,6),
  close_fwd_adj DECIMAL(18,6),
  pre_close_fwd_adj DECIMAL(18,6),
  adjustment_type STRING,
  source_system STRING,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (trade_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/dwd/stock_daily_clean';

CREATE EXTERNAL TABLE IF NOT EXISTS dwd.index_daily_clean (
  index_code STRING,
  open DECIMAL(18,6),
  high DECIMAL(18,6),
  low DECIMAL(18,6),
  close DECIMAL(18,6),
  pre_close DECIMAL(18,6),
  volume DECIMAL(24,6),
  amount DECIMAL(24,6),
  source_system STRING,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (trade_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/dwd/index_daily_clean';

CREATE EXTERNAL TABLE IF NOT EXISTS dwd.instrument_status_daily (
  instrument STRING,
  is_st BOOLEAN,
  is_suspended BOOLEAN,
  is_long_suspended BOOLEAN,
  listing_date DATE,
  listing_age_trading_days INT,
  is_new_listing BOOLEAN,
  is_trade_eligible BOOLEAN,
  source_system STRING,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (trade_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/dwd/instrument_status_daily';

CREATE EXTERNAL TABLE IF NOT EXISTS dwd.fundamental_pit (
  instrument STRING,
  report_period DATE,
  announcement_date DATE,
  availability_date DATE,
  roe DECIMAL(28,8),
  net_profit_yoy DECIMAL(28,8),
  pe_ttm DECIMAL(28,8),
  pb DECIMAL(28,8),
  turnover_rate DECIMAL(28,8),
  source_system STRING,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (trade_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/dwd/fundamental_pit';

CREATE EXTERNAL TABLE IF NOT EXISTS dwd.dividend_pit (
  instrument STRING,
  announcement_date DATE,
  availability_date DATE,
  record_date DATE,
  ex_dividend_date DATE,
  payment_date DATE,
  dividend_cash DECIMAL(28,8),
  bonus_share_ratio DECIMAL(28,8),
  transfer_share_ratio DECIMAL(28,8),
  source_system STRING,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (trade_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/dwd/dividend_pit';

CREATE EXTERNAL TABLE IF NOT EXISTS dwd.industry_pit (
  instrument STRING,
  industry_standard STRING,
  industry_level STRING,
  industry_code STRING,
  industry_name STRING,
  effective_date DATE,
  announcement_date DATE,
  availability_date DATE,
  source_system STRING,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (trade_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/dwd/industry_pit';

CREATE EXTERNAL TABLE IF NOT EXISTS dws.factor_panel (
  instrument STRING,
  ret_20d DECIMAL(28,8),
  ret_60d DECIMAL(28,8),
  ma_20d DECIMAL(28,8),
  ma_60d DECIMAL(28,8),
  ma_slope_20d DECIMAL(28,8),
  volatility_20d DECIMAL(28,8),
  max_drawdown_20d DECIMAL(28,8),
  roe DECIMAL(28,8),
  net_profit_yoy DECIMAL(28,8),
  avg_amount_20d DECIMAL(28,8),
  turnover_20d DECIMAL(28,8),
  pe_ttm DECIMAL(28,8),
  pb DECIMAL(28,8),
  industry_standard STRING,
  industry_level1 STRING,
  is_st BOOLEAN,
  is_suspended BOOLEAN,
  is_long_suspended BOOLEAN,
  is_new_listing BOOLEAN,
  is_trade_eligible BOOLEAN,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (trade_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/dws/factor_panel';

CREATE EXTERNAL TABLE IF NOT EXISTS ads.signal (
  instrument STRING,
  signal_name STRING,
  signal_value DECIMAL(28,8),
  signal_rank INT,
  signal_group STRING,
  is_validated_factor BOOLEAN,
  validation_batch_id STRING,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (trade_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/ads/signal';

CREATE EXTERNAL TABLE IF NOT EXISTS ads.candidate_pool (
  instrument STRING,
  is_trade_eligible BOOLEAN,
  exclude_reason STRING,
  selection_score DECIMAL(28,8),
  selection_rank INT,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (trade_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/ads/candidate_pool';

CREATE EXTERNAL TABLE IF NOT EXISTS ads.target_portfolio (
  instrument STRING,
  target_weight DECIMAL(18,8),
  target_rank INT,
  portfolio_rule_id STRING,
  max_single_name_weight DECIMAL(18,8),
  expected_turnover DECIMAL(18,8),
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (trade_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/ads/target_portfolio';

CREATE EXTERNAL TABLE IF NOT EXISTS ads.rebalance_suggestion (
  instrument STRING,
  current_weight DECIMAL(18,8),
  target_weight DECIMAL(18,8),
  buy_shares BIGINT,
  sell_shares BIGINT,
  adjust_reason STRING,
  estimated_cost DECIMAL(18,6),
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (trade_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/ads/rebalance_suggestion';

CREATE EXTERNAL TABLE IF NOT EXISTS ads.strategy_suggestion (
  instrument STRING,
  strategy_id STRING,
  horizon_label STRING,
  review_frequency STRING,
  suggestion_action STRING,
  signal_score DECIMAL(18,8),
  strategy_rank INT,
  confidence STRING,
  reason STRING,
  risk_note STRING,
  suggested_holding_days_min INT,
  suggested_holding_days_max INT,
  is_validated_strategy BOOLEAN,
  is_research_only BOOLEAN,
  created_batch_id STRING,
  created_ts TIMESTAMP
)
PARTITIONED BY (trade_date DATE)
STORED AS PARQUET
LOCATION '/quant/v1/ads/strategy_suggestion';
