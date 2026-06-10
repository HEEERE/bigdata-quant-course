# v1 Daily Production Tasks

## Purpose

This runbook wires the first four production tasks into the v1 research pipeline.

Tasks:

- Task A: collect daily market raw data from TuShare or AKShare. The bundled
  pipeline defaults stock daily bars to TuShare and uses AKShare for the stock
  universe, indices, adjustment factors, status, and calendar.
- Task B: collect fundamentals, valuation, dividends, and industry raw data from TuShare.
- Task C: build DWD clean/PIT tables with Spark.
- Task D: build `dws.factor_panel` with Spark.

## Prerequisites

Install Python dependencies:

```bash
./bin/bootstrap-python-env.sh
```

If `.venv` creation fails on Debian/Ubuntu, install the venv package first:

```bash
sudo apt install python3.12-venv
```

Start storage/query services when writing to HDFS/Hive:

```bash
./bin/start-hdfs.sh
./bin/start-hive.sh
./bin/init-quant-warehouse.sh
./bin/create-hive-tables.sh
```

Check the runnable environment:

```bash
./bin/healthcheck.sh
```

Task B requires a TuShare token:

```bash
export TUSHARE_TOKEN='your-token'
```

If the token only has daily non-adjusted stock bar permission, use restricted mode:

```bash
export TUSHARE_PERMISSION_MODE=restricted
```

Restricted mode skips TuShare interfaces that require extra permissions. `raw.financials`
and `raw.dividend` are allowed to be absent; `raw.industry` falls back to the coarser
`stock_basic` industry field.

## Task A: Daily Market Raw Collection

Collect stock daily bars, index daily bars, forward-adjustment factors, trading status, and trading calendar.

```bash
export TUSHARE_TOKEN='your-token'

./bin/run-task-a-market-raw.sh \
  --start-date 2026-04-29 \
  --end-date 2026-04-29 \
  --stock-daily-source tushare
```

Development dry run without HDFS:

```bash
./bin/run-task-a-market-raw.sh \
  --start-date 2026-04-29 \
  --end-date 2026-04-29 \
  --limit 5 \
  --no-hdfs
```

Outputs:

- `raw.stock_daily`
- `raw.index_daily`
- `raw.adjust_factor`
- `raw.trading_status`
- `raw.trading_calendar`

Raw writes are append-only by `ingest_date` and `ingest_batch_id`.

## Task B: Fundamental and Dividend Raw Collection

Collect financial indicators, daily valuation metrics, dividends, and industry classification.

```bash
./bin/run-task-b-fundamental-raw.sh \
  --start-date 2026-04-29 \
  --end-date 2026-04-29
```

Development dry run without HDFS:

```bash
./bin/run-task-b-fundamental-raw.sh \
  --start-date 2026-04-29 \
  --end-date 2026-04-29 \
  --limit 5 \
  --no-hdfs
```

Outputs:

- `raw.financials`
- `raw.dividend`
- `raw.industry`

Valuation metrics from `daily_basic` are stored in `raw.financials` with `statement_type='daily_basic'`, preserving the v1 table contract.

Restricted TuShare mode:

```bash
TUSHARE_PERMISSION_MODE=restricted ./bin/run-task-b-fundamental-raw.sh \
  --start-date 2026-04-29 \
  --end-date 2026-04-29
```

In restricted mode, Task B does not call `fina_indicator`, `daily_basic`, `dividend`,
or `index_member_all`. Downstream DWD/DWS jobs keep the corresponding quality,
valuation, and dividend fields nullable.

## ODS: Raw Standardization

Normalize source snapshots into canonical names and types before DWD processing.

```bash
./bin/run-task-ods.sh --job all
```

Outputs:

- `ods.stock_daily`
- `ods.index_daily`
- `ods.adjust_factor`
- `ods.trading_status`
- `ods.trading_calendar`
- `ods.financials`
- `ods.dividend`
- `ods.industry`

## Task C: Standardization and Alignment

Spark builds cleaned market data, status data, point-in-time event data, and the trade calendar.

```bash
./bin/run-task-c-build-dwd.sh --end-date 2026-04-29
```

Outputs:

- `dwd.stock_daily_clean`
- `dwd.index_daily_clean`
- `dwd.instrument_status_daily`
- `dwd.fundamental_pit`
- `dwd.dividend_pit`
- `dwd.industry_pit`
- `dwd.trade_calendar`

Important semantics:

- Raw prices are preserved.
- Forward-adjusted columns are explicit.
- Fundamentals use conservative `availability_date` visibility.
- Dividends and industries also use point-in-time visibility.
- Raw is never overwritten.

## Task D: Research Wide Table Production

Spark builds the research factor panel.

```bash
./bin/run-task-d-build-factor-panel.sh \
  --start-date 2026-01-01 \
  --end-date 2026-04-29
```

Output:

- `dws.factor_panel`

Current v1 fields include:

- Returns: `ret_20d`, `ret_60d`
- Moving averages: `ma_20d`, `ma_60d`, `ma_slope_20d`
- Risk: `volatility_20d`, `max_drawdown_20d`
- Liquidity/tradability: `avg_amount_20d`, `turnover_20d`
- Quality/valuation: `roe`, `net_profit_yoy`, `pe_ttm`, `pb`
- Industry label: `industry_standard`, `industry_level1`

## Task E: Strategy Suggestions

Build research-only ultra-short and medium-short suggestions:

```bash
./bin/run-task-e-strategy-suggestions.sh \
  --start-date 2026-01-01 \
  --end-date 2026-04-29
```

Output:

- `ads.strategy_suggestion`

Horizons:

- `ultra_short`: 1-5 trading days, refreshed daily.
- `medium_short`: 10-20 trading days, reviewed weekly.

The output includes action, score, rank, confidence, reason, and risk note. `RESEARCH_CANDIDATE`
does not mean an executable order; `is_validated_strategy=false` remains set until formal factor
validation and realistic backtesting are completed.

## Production Order

Run in this order after market close:

1. Task A: market raw collection.
2. Task B: fundamental/dividend raw collection.
3. ODS standardization from raw snapshots.
4. Task C: DWD standardization and point-in-time alignment.
5. Task D: DWS factor panel production.
6. Task E: ADS ultra-short and medium-short research suggestions.

Single-command pipeline:

```bash
./bin/run-v1-daily-pipeline.sh 2026-04-29 2026-04-29
```

Do not use `dws.factor_panel` for portfolio construction until factor validation gates are implemented and passed.
