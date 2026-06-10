# v1 Data Contract

## Purpose

This document defines the layer 1 and layer 2 data contract for the v1 A-share research pipeline. The goal is to turn external APIs into an auditable local market database, not to start strategy logic early.

Covered layers:

- Layer 1: data collection from AKShare and TuShare into immutable raw tables.
- Layer 2: HDFS storage, Spark normalization/alignment/adjustment, and Hive tables for queryable datasets.

Out of scope for this contract:

- Factor admission and scoring rules.
- Portfolio construction.
- RQAlpha backtesting implementation.
- Auto-trading or broker integration.

## Six Fixed Data Rules

| Rule | v1 Decision |
| --- | --- |
| Unified key | Canonical research key is `trade_date + instrument`. `trade_date` uses `yyyy-MM-dd`; `instrument` uses normalized A-share code format `000001.SZ` / `600000.SH`. |
| Unified trading calendar | All market, fundamental, dividend, and industry datasets align to one A-share trading calendar. The v1 calendar source is AKShare. |
| Unified adjustment policy | Raw prices are always preserved. Research features use forward-adjusted prices. Adjustment type must be explicit in column names and metadata. |
| Unified time semantics | Fundamentals, dividends, and classifications must distinguish `report_period`, `announcement_date`, and `availability_date`. Point-in-time joins use `availability_date`, never future report data. |
| Unified source priority | Market data and trading calendar primary source: AKShare. Fundamentals, dividends, and industry classification primary source: TuShare. Every raw record carries `source_system`. |
| Raw append-only | Raw tables are immutable snapshots. Raw jobs append by `ingest_date` / `ingest_batch_id`; cleaning, dedupe, normalization, and derivation happen only downstream. |

## Canonical Identifiers

### Instrument

Canonical `instrument` format:

- Shenzhen: `000001.SZ`
- Shanghai: `600000.SH`
- Beijing Stock Exchange can be added only after the v1 A-share scope document is updated.

Source code examples:

| Source field | Example | Canonical `instrument` |
| --- | --- | --- |
| TuShare `ts_code` | `000001.SZ` | `000001.SZ` |
| AKShare symbol/code | `000001` plus exchange context | `000001.SZ` |
| AKShare market-prefixed code | `sz000001` | `000001.SZ` |

No downstream table may depend on a source-specific symbol field as its primary identifier.

### Date Fields

| Field | Meaning |
| --- | --- |
| `trade_date` | Canonical trading date used for daily alignment and research joins. |
| `calendar_date` | Natural calendar date, including non-trading days when needed. |
| `report_period` | Financial statement period end date, such as quarter-end. |
| `announcement_date` | Date a financial report, dividend plan, or classification event was announced. |
| `availability_date` | First trading date when the record is allowed to be used by research/backtests. If exact announcement timestamp is unavailable, use the next trading day after `announcement_date` conservatively. |
| `effective_date` | Date an index membership, industry classification, or event becomes effective when separately available. |
| `ingest_date` | Date the raw snapshot was collected. This is operational metadata, not research availability. |

## Layer 1 Raw Collection Contract

Raw collection stores source snapshots with enough metadata to reproduce and audit ingestion. Raw tables may contain source-native fields, but must also include the required audit fields below.

Required audit fields for every raw table:

- `source_system`
- `source_endpoint`
- `ingest_date`
- `ingest_batch_id`
- `ingest_ts`
- `raw_payload_hash`

Raw tables for v1:

| Table | Primary source | Grain | Required notes |
| --- | --- | --- | --- |
| `raw.stock_daily` | AKShare | one row per `trade_date + instrument + ingest_batch_id` | Preserve raw OHLCV and amount. Do not overwrite earlier snapshots. |
| `raw.index_daily` | AKShare | one row per `trade_date + index_code + ingest_batch_id` | Required for CSI 300 benchmark and optional CSI 500. |
| `raw.adjust_factor` | AKShare | one row per `trade_date + instrument + ingest_batch_id` | Store raw adjustment factor; downstream decides adjusted columns. |
| `raw.trading_status` | AKShare | one row per `trade_date + instrument + ingest_batch_id` | Used for suspension, ST, listing-age, and tradability filters. |
| `raw.trading_calendar` | AKShare | one row per `calendar_date + exchange + ingest_batch_id` | The canonical calendar is derived from this table. |
| `raw.financials` | TuShare | one row per `instrument + report_period + statement_type + announcement_date + ingest_batch_id` | Must preserve report/announcement semantics. |
| `raw.dividend` | TuShare | one row per `instrument + announcement_date + plan_id + ingest_batch_id` | Must preserve announcement/effective/ex-dividend dates if available. |
| `raw.industry` | TuShare | one row per `instrument + industry_standard + effective_date + ingest_batch_id` | v1 standard is Shenwan Level 1. |

## Layer 2 Engineering Contract

Layer 2 turns raw snapshots into canonical tables. Spark is responsible for deterministic transformations; Hive exposes stable table names; HDFS stores historical Parquet files.

### Storage Layers

| Layer | Purpose | Mutability |
| --- | --- | --- |
| `raw` | Immutable source snapshots | Append-only |
| `ods` | Source fields normalized into canonical names and types | Rebuildable from raw |
| `dwd` | Cleaned, aligned, point-in-time safe daily detail tables | Rebuildable from raw/ods |
| `dws` | Research wide tables and factor panels | Rebuildable from dwd |
| `ads` | Signals, target portfolios, rebalance suggestions | Rebuildable from dws/dwd |

### HDFS Path Convention

Canonical table files use Parquet and date-first partitions:

```text
/quant/v1/{layer}/{table_name}/trade_date=yyyy-MM-dd/
/quant/v1/raw/{table_name}/ingest_date=yyyy-MM-dd/
```

Rules:

- Use Parquet as the primary storage format.
- Do not use CSV as long-term canonical storage.
- Prefer `trade_date` partitioning for canonical daily tables.
- Use `ingest_date` partitioning for raw snapshots.
- Do not partition first by stock code in v1.

### Required Canonical Tables

| Table | Grain | Key fields | Purpose |
| --- | --- | --- | --- |
| `dwd.trade_calendar` | one row per calendar date | `calendar_date`, `exchange` | Unified A-share trading calendar. |
| `dwd.stock_daily_clean` | one row per `trade_date + instrument` | `trade_date`, `instrument` | Cleaned daily stock bars with raw and forward-adjusted price columns. |
| `dwd.index_daily_clean` | one row per `trade_date + index_code` | `trade_date`, `index_code` | Cleaned benchmark bars. |
| `dwd.instrument_status_daily` | one row per `trade_date + instrument` | `trade_date`, `instrument` | ST, suspension, listing age, and tradability flags. |
| `dwd.fundamental_pit` | one row per `trade_date + instrument` where data is available | `trade_date`, `instrument` | Point-in-time safe fundamentals using `availability_date`. |
| `dwd.dividend_pit` | one row per `trade_date + instrument` where data is available | `trade_date`, `instrument` | Point-in-time safe dividend information. |
| `dwd.industry_pit` | one row per `trade_date + instrument` | `trade_date`, `instrument` | Point-in-time safe industry classification. |
| `dws.factor_panel` | one row per `trade_date + instrument` | `trade_date`, `instrument` | Research feature panel built only after data contracts are stable. |
| `ads.strategy_suggestion` | one row per `trade_date + instrument + strategy_id` | `trade_date`, `instrument`, `strategy_id` | Research-only ultra-short and medium-short suggestions with scores, ranks, reasons, and risk notes. |

## Adjustment Semantics

`dwd.stock_daily_clean` must preserve raw prices and explicit adjusted prices:

- Raw price columns: `open`, `high`, `low`, `close`, `pre_close`.
- Adjustment factor column: `adj_factor`.
- Forward-adjusted columns: `open_fwd_adj`, `high_fwd_adj`, `low_fwd_adj`, `close_fwd_adj`, `pre_close_fwd_adj`.
- `adjustment_type` metadata value for research features: `forward_adjusted`.

No module may mix raw, forward-adjusted, or backward-adjusted prices without explicit mapping.

## Point-in-Time Semantics

Fundamentals, dividends, and industry records are not usable merely because their `report_period` is old. They become usable only on or after `availability_date`.

Conservative v1 rule:

- If the source provides exact public timestamp, map it to the first trading date after the timestamp is observable after close.
- If only `announcement_date` is available, set `availability_date` to the next trading day after `announcement_date`.
- Never join future fundamentals into a historical `trade_date`.

## Source Priority and Mixing Rules

| Domain | Primary source | Secondary source policy |
| --- | --- | --- |
| Stock daily bars | AKShare | TuShare may be used only after explicit contract update and source field mapping. |
| Index daily bars | AKShare | Same as above. |
| Adjustment factors | AKShare | Same as above. |
| Trading calendar | AKShare | Same as above. |
| Trading status | AKShare | Same as above. |
| Fundamentals | TuShare | AKShare may be used only as temporary raw side table, never silently merged into canonical fields. |
| Dividends | TuShare | Same as fundamentals. |
| Industry classification | TuShare | v1 standard is Shenwan Level 1. |

If a canonical field changes source, the change must be reflected in this document, `config/data_contract.v1.yaml`, relevant Spark jobs, and downstream documentation.

## Minimum Validation Gates

A dataset is not allowed into `dwd` unless it passes these checks:

- Required key fields are non-null.
- `trade_date` aligns to the canonical calendar where applicable.
- `instrument` follows canonical code format.
- Raw rows retain `source_system`, `ingest_batch_id`, and `raw_payload_hash`.
- Duplicate canonical keys are resolved deterministically downstream, never by overwriting raw.
- Point-in-time datasets use `availability_date` for research visibility.
