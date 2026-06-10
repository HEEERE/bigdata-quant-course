# v1 System Scope

## Purpose

The first version is a research-first A-share quantitative research pipeline. It is designed to make historical data, factor research, and backtests reproducible before any execution automation is considered.

This project must not optimize for a broad demo or an early trading bot. The immediate goal is a small, auditable research system with consistent data semantics.

## Fixed Scope

| Boundary | v1 Decision |
| --- | --- |
| Market | A-share only |
| Data frequency | Daily source data; daily ultra-short review and weekly medium-short review |
| Strategy direction | Ultra-short (1-5 trading days) and medium-short (10-20 trading days) research suggestions |
| Account direction | Long-only |
| Execution | No automatic order placement; produce rebalance suggestion sheets only |
| Primary goal | Reproducible research, data consistency, and realistic validation |

## Non-Goals

The following are explicitly out of scope for v1:

- Auto-trading or broker integration.
- Low-latency market data and intraday execution.
- Multi-asset research beyond A-shares.
- Deep learning, reinforcement learning, or complex execution algorithms.
- Strategy expansion before the data foundation and factor validation are stable.

## Required Research Boundaries

These boundaries are fixed for v1 and must not be changed silently. Any future change requires updates to this document, `config/system_scope.v1.yaml`, code, and downstream documentation.

| Boundary | v1 Decision |
| --- | --- |
| Market scope | A-share only; exclude ST stocks, long suspensions, and stocks listed for fewer than 60 trading days |
| Data source priority | Market data primary: AKShare; fundamentals, dividends, and industry classification primary: TuShare; industry standard: Shenwan Level 1; source tags required on raw records |
| Rebalancing frequency | Target portfolios remain weekly; ultra-short research suggestions refresh daily after close |
| Adjustment policy | Preserve raw prices; use forward-adjusted prices for research features unless explicitly configured otherwise |
| Factor groups | Trend, Risk, Quality, Tradability/Liquidity |
| Benchmark | CSI 300 primary; CSI 500 optional secondary benchmark |

## Architecture Fit

The current stack is batch-research oriented:

- HDFS is used for historical, append-oriented storage.
- Spark is used for cleaning, alignment, adjustment, and batch feature generation.
- Hive is used as the canonical table catalog and SQL query entry point.
- RQAlpha is reserved for standardized backtesting after upstream signals and target portfolios are produced.

Because this stack favors historical processing and periodic production, v1 intentionally avoids low-latency execution plumbing.

## Strategy Suggestion Horizons

- `ultra_short`: 1-5 trading days, daily after-close refresh, trend/liquidity/risk inputs.
- `medium_short`: 10-20 trading days, weekly review, trend/risk/liquidity plus available quality inputs.
- Both are research-only until factor admission tests, transaction-cost modeling, and realistic backtests pass.
- Neither strategy permits intraday execution, broker integration, or automatic order placement.

## First Inspectable Output

The first execution-facing artifact is not an order. It is a rebalance suggestion sheet with:

- `trade_date`
- `instrument`
- `current_weight`
- `target_weight`
- `buy_shares`
- `sell_shares`
- `adjust_reason`
- `estimated_cost`

This sheet is downstream of data validation, factor evaluation, target portfolio generation, and realistic backtesting.
