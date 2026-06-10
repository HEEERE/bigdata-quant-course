# v1 Data Engineering Layer

## Purpose

Layer 2 turns immutable API snapshots into reproducible research datasets. It is the production line between data collection and factor research.

Responsibilities:

- HDFS stores historical Parquet data with stable paths.
- Spark performs batch cleaning, alignment, adjustment, point-in-time mapping, and feature table production.
- Hive registers stable databases and tables so every stage is independently queryable.

Strategy scoring belongs only in the downstream ADS job. This engineering layer must not contain broker integration or auto-trading logic.

## Layer Model

| Layer | Role | Storage rule | Partition rule | Rebuild rule |
| --- | --- | --- | --- | --- |
| `raw` | Original ingestion snapshots | Parquet only; append-only | `ingest_date` | Never overwritten |
| `ods` | Source fields standardized into canonical names and types | Parquet only | Prefer source event date or `ingest_date` when no event date exists | Rebuildable from raw |
| `dwd` | Cleaned, aligned, point-in-time safe detail tables | Parquet only | `trade_date` for daily aligned tables | Rebuildable from raw/ods |
| `dws` | Research wide tables and factor panels | Parquet only | `trade_date` | Rebuildable from dwd |
| `ads` | Signals, candidate pools, target portfolios, rebalance suggestions | Parquet only | `trade_date` | Rebuildable from dws/dwd |

## HDFS Path Standard

All v1 datasets live under `/quant/v1`.

```text
/quant/v1/raw/{table_name}/ingest_date=yyyy-MM-dd/
/quant/v1/ods/{table_name}/{partition_field}=yyyy-MM-dd/
/quant/v1/dwd/{table_name}/trade_date=yyyy-MM-dd/
/quant/v1/dws/{table_name}/trade_date=yyyy-MM-dd/
/quant/v1/ads/{table_name}/trade_date=yyyy-MM-dd/
```

Rules:

- Parquet is the only primary storage format.
- CSV may be used only for external exchange or manual inspection exports.
- Do not partition first by `instrument` in v1.
- Daily research tables partition by `trade_date`.
- Raw snapshots partition by `ingest_date`.
- Every Spark write must log target layer, table, partition, input tables, input partitions, and batch id.

## Hive Database Contract

Stable Hive databases:

- `raw`
- `ods`
- `dwd`
- `dws`
- `ads`

Hive tables are the query contract. Spark jobs may change internal code, but they must not silently change table names, keys, adjustment semantics, or partition fields.

## Spark Job Boundaries

| Job | Inputs | Outputs | Main checks |
| --- | --- | --- | --- |
| `raw_to_ods_market_daily` | `raw.stock_daily`, `raw.index_daily`, `raw.adjust_factor`, `raw.trading_status`, `raw.trading_calendar` | `ods.stock_daily`, `ods.index_daily`, `ods.adjust_factor`, `ods.trading_status`, `ods.trading_calendar` | Canonical dates, canonical instruments, audit fields present |
| `raw_to_ods_fundamental_events` | `raw.financials`, `raw.dividend`, `raw.industry` | `ods.financials`, `ods.dividend`, `ods.industry` | Report/announcement/effective dates preserved |
| `ods_to_dwd_calendar_status` | `ods.trading_calendar`, `ods.trading_status` | `dwd.trade_calendar`, `dwd.instrument_status_daily` | Unified calendar, ST/suspension/new-listing filters |
| `ods_to_dwd_market_clean` | `ods.stock_daily`, `ods.index_daily`, `ods.adjust_factor`, `dwd.trade_calendar` | `dwd.stock_daily_clean`, `dwd.index_daily_clean` | Calendar alignment, raw prices preserved, forward-adjusted prices explicit |
| `ods_to_dwd_pit_events` | `ods.financials`, `ods.dividend`, `ods.industry`, `dwd.trade_calendar` | `dwd.fundamental_pit`, `dwd.dividend_pit`, `dwd.industry_pit` | `availability_date` used for visibility |
| `dwd_to_dws_factor_panel` | `dwd.stock_daily_clean`, `dwd.instrument_status_daily`, `dwd.fundamental_pit`, `dwd.industry_pit` | `dws.factor_panel` | Uses only validated dwd data; no future information |
| `dws_to_ads_research_outputs` | `dws.factor_panel`, `dwd.stock_daily_clean`, `dwd.instrument_status_daily` | `ads.signal`, `ads.candidate_pool`, `ads.target_portfolio`, `ads.rebalance_suggestion`, `ads.strategy_suggestion` | Strategy suggestions remain research-only until validation gates pass |

## Write Semantics

Raw layer:

- Append only.
- New batch writes a new `ingest_batch_id`.
- Never delete or overwrite old raw partitions from a production job.

ODS/DWD/DWS/ADS layers:

- Rebuildable from upstream layers.
- A job may replace its own target partitions only after validation succeeds.
- Partial failed writes must not become visible as successful partitions.
- Every output table must include `created_batch_id` and `created_ts`.

## Partition Rules

Preferred partitions:

| Layer | Table type | Partition field |
| --- | --- | --- |
| raw | all raw snapshots | `ingest_date` |
| ods | daily market data | `trade_date` |
| ods | event/fundamental data | `ingest_date` or event date when stable |
| dwd | aligned daily data | `trade_date` |
| dws | factor/research panel | `trade_date` |
| ads | signals and portfolio artifacts | `trade_date` |

Do not create `instrument=...` as the first partition level in v1. Most research jobs scan dates or date ranges, not individual stock directories.

## Minimum Quality Gates

Before writing a downstream partition, Spark jobs must check:

- Required keys are non-null.
- Canonical date format is valid.
- Canonical `instrument` format is valid where applicable.
- No duplicate canonical keys remain in the target partition.
- Daily tables align to `dwd.trade_calendar`.
- Price semantics are explicit: raw vs forward-adjusted.
- Point-in-time tables use `availability_date`.
- Output row counts and rejected row counts are logged.

## First Implementation Order

1. Create Hive databases and external tables.
2. Create HDFS directories for `/quant/v1/{raw,ods,dwd,dws,ads}`.
3. Implement raw-to-ods normalization jobs.
4. Implement dwd calendar and status jobs.
5. Implement cleaned daily market tables with explicit forward-adjusted columns.
6. Implement point-in-time fundamentals/dividends/industry tables.
7. Only after these are stable, produce `dws.factor_panel` and `ads` outputs.
