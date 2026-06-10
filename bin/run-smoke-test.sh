#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
SMOKE_ROOT=${SMOKE_ROOT:-file://$PROJECT_ROOT/data/smoke/quant/v1}
export PYTHONPATH="$PROJECT_ROOT/src:${PYTHONPATH:-}"

rm -rf "$PROJECT_ROOT/data/smoke"
mkdir -p "$PROJECT_ROOT/data/smoke"

"$PROJECT_ROOT/.venv/bin/python" - <<'PY'
from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import pandas as pd

root = Path('data/smoke/quant/v1')
ingest_date = '2026-04-29'
batch = 'smoke_batch'
instruments = ['000001.SZ', '600000.SH']
calendar = []
current = date(2025, 1, 1)
while current <= date(2026, 4, 29):
    if current.weekday() < 5:
        calendar.append(current.isoformat())
    current += timedelta(days=1)
market_dates = calendar[-80:]

def write(table, rows):
    path = root / 'raw' / table / f'ingest_date={ingest_date}'
    path.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_parquet(path / f'{batch}.parquet', index=False)

def audit(row, endpoint):
    out = dict(row)
    out.update({
        'source_system': 'SMOKE',
        'source_endpoint': endpoint,
        'ingest_batch_id': batch,
        'ingest_ts': '2026-04-29T18:00:00+08:00',
        'raw_payload_hash': f'hash_{endpoint}_{len(str(row))}',
    })
    return out

stock_rows = []
adj_rows = []
status_rows = []
for i, d in enumerate(market_dates):
    for j, inst in enumerate(instruments):
        base = 10 + j * 5 + i * 0.05
        stock_rows.append(audit({
            'trade_date': d,
            'instrument': inst,
            'source_symbol': inst[:6],
            'open': base,
            'high': base + 0.2,
            'low': base - 0.2,
            'close': base + 0.1,
            'pre_close': base - 0.05,
            'volume': 1000000 + i * 1000,
            'amount': (1000000 + i * 1000) * (base + 0.1),
        }, 'stock_daily'))
        adj_rows.append(audit({
            'trade_date': d,
            'instrument': inst,
            'source_symbol': inst.lower().replace('.', ''),
            'adj_factor': 1.0,
        }, 'adjust_factor'))
        status_rows.append(audit({
            'trade_date': d,
            'instrument': inst,
            'source_symbol': inst[:6],
            'is_st': False,
            'is_suspended': False,
            'suspension_reason': None,
            'listing_date': '2025-01-01',
            'delisting_date': None,
        }, 'trading_status'))
write('stock_daily', stock_rows)
write('adjust_factor', adj_rows)
write('trading_status', status_rows)

index_rows = []
for i, d in enumerate(market_dates):
    base = 3500 + i
    index_rows.append(audit({
        'trade_date': d,
        'index_code': '000300.SH',
        'source_symbol': 'sh000300',
        'open': base,
        'high': base + 10,
        'low': base - 10,
        'close': base + 5,
        'pre_close': base - 2,
        'volume': 100000000,
        'amount': 200000000000,
    }, 'index_daily'))
write('index_daily', index_rows)

cal_rows = []
for idx, d in enumerate(calendar):
    cal_rows.append(audit({
        'calendar_date': d,
        'exchange': 'A_SHARE',
        'is_trading_day': True,
        'previous_trade_date': calendar[idx - 1] if idx else None,
        'next_trade_date': calendar[idx + 1] if idx < len(calendar) - 1 else None,
    }, 'trading_calendar'))
write('trading_calendar', cal_rows)

fin_rows = []
for inst in instruments:
    for metric, value in [('roe', 12.5), ('netprofit_yoy', 8.2), ('pe_ttm', 11.0), ('pb', 1.2), ('turnover_rate', 0.8)]:
        fin_rows.append(audit({
            'instrument': inst,
            'source_symbol': inst,
            'report_period': '2025-12-31',
            'statement_type': 'smoke',
            'announcement_date': '2026-01-15',
            'fiscal_year': 2025,
            'fiscal_quarter': 4,
            'metric_name': metric,
            'metric_value': value,
            'currency': 'CNY',
        }, 'financials'))
write('financials', fin_rows)

write('dividend', [audit({
    'instrument': inst,
    'source_symbol': inst,
    'plan_id': f'{inst}_2025',
    'announcement_date': '2026-02-01',
    'record_date': '2026-02-10',
    'ex_dividend_date': '2026-02-11',
    'payment_date': '2026-02-20',
    'dividend_cash': 0.1,
    'bonus_share_ratio': 0.0,
    'transfer_share_ratio': 0.0,
}, 'dividend') for inst in instruments])

write('industry', [audit({
    'instrument': inst,
    'source_symbol': inst,
    'industry_standard': 'Shenwan_Level_1',
    'industry_level': 'L1',
    'industry_code': '801010',
    'industry_name': 'Banking',
    'effective_date': '2025-01-01',
    'announcement_date': '2025-01-01',
}, 'industry') for inst in instruments])
print(f'wrote smoke raw data under {root}')
PY

./bin/run-task-ods.sh --hdfs-root "$SMOKE_ROOT" --job all
./bin/run-task-c-build-dwd.sh --hdfs-root "$SMOKE_ROOT" --end-date 2026-04-29
./bin/run-task-d-build-factor-panel.sh --hdfs-root "$SMOKE_ROOT" --start-date 2026-01-01 --end-date 2026-04-29
./bin/run-task-e-strategy-suggestions.sh --hdfs-root "$SMOKE_ROOT" --start-date 2026-01-01 --end-date 2026-04-29

"$PROJECT_ROOT/.venv/bin/python" - <<'PY'
from pathlib import Path
import pandas as pd
panel_root = Path('data/smoke/quant/v1/dws/factor_panel')
files = list(panel_root.glob('trade_date=*/*.parquet'))
if not files:
    raise SystemExit('smoke failed: no factor_panel parquet files')
frames = [pd.read_parquet(file) for file in files]
rows = sum(len(frame) for frame in frames)
print(f'smoke factor_panel files={len(files)} rows={rows}')
if len(files) != 80 or rows != 160:
    raise SystemExit(f'smoke failed: expected files=80 rows=160, got files={len(files)} rows={rows}')
eligible_rows = sum(int(frame['is_trade_eligible'].fillna(False).sum()) for frame in frames)
if eligible_rows != rows:
    raise SystemExit(f'smoke failed: expected all rows trade eligible, got {eligible_rows}/{rows}')

suggestion_root = Path('data/smoke/quant/v1/ads/strategy_suggestion')
suggestion_partitions = list(suggestion_root.glob('trade_date=*'))
suggestion_files = list(suggestion_root.glob('trade_date=*/*.parquet'))
suggestion_frames = [pd.read_parquet(file) for file in suggestion_files]
suggestion_rows = sum(len(frame) for frame in suggestion_frames)
print(
    f'smoke strategy_suggestion partitions={len(suggestion_partitions)} '
    f'files={len(suggestion_files)} rows={suggestion_rows}'
)
if len(suggestion_partitions) != 80 or suggestion_rows != 320:
    raise SystemExit(
        f'smoke failed: expected strategy partitions=80 rows=320, '
        f'got partitions={len(suggestion_partitions)} rows={suggestion_rows}'
    )
suggestions = pd.concat(suggestion_frames, ignore_index=True)
expected_strategies = {'ultra_short', 'medium_short'}
if set(suggestions['strategy_id']) != expected_strategies:
    raise SystemExit(f"smoke failed: strategy ids={sorted(set(suggestions['strategy_id']))}")
candidate_strategies = set(
    suggestions.loc[suggestions['suggestion_action'] == 'RESEARCH_CANDIDATE', 'strategy_id']
)
if candidate_strategies != expected_strategies:
    raise SystemExit(f'smoke failed: strategies without research candidates={expected_strategies - candidate_strategies}')
if not suggestions['is_research_only'].all() or suggestions['is_validated_strategy'].any():
    raise SystemExit('smoke failed: strategy research/validation flags are incorrect')
PY
