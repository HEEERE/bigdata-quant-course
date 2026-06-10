from __future__ import annotations

import argparse
import os
from dataclasses import dataclass
from typing import Iterable

import pandas as pd

from quant_pipeline.common.ids import iso_to_yyyymmdd, new_batch_id, normalize_instrument, yyyymmdd_to_iso
from quant_pipeline.common.raw_io import add_audit_columns, write_raw_parquet


def _import_tushare():
    try:
        import tushare as ts
    except ImportError as exc:
        raise SystemExit("Missing dependency: install requirements.txt before running task B") from exc
    return ts


def _num(value):
    return pd.to_numeric(value, errors="coerce")


def _pro_call(pro, api_name: str, **kwargs):
    fn = getattr(pro, api_name, None)
    if fn is not None:
        return fn(**kwargs)
    return pro.query(api_name, **kwargs)


def _is_permission_error(exc: Exception) -> bool:
    text = str(exc)
    return "没有接口" in text and "访问权限" in text


def _stock_universe(pro, limit: int | None = None) -> list[str]:
    df = pro.stock_basic(exchange="", list_status="L", fields="ts_code,symbol,name,area,industry,market,list_date")
    instruments = [normalize_instrument(code) for code in df["ts_code"].tolist()]
    instruments = [item for item in instruments if item]
    instruments = sorted(set(instruments))
    return instruments[:limit] if limit else instruments


def collect_financial_indicators(pro, instruments: Iterable[str], start_date: str, end_date: str) -> pd.DataFrame:
    metric_cols = ["roe", "roe_dt", "netprofit_yoy", "grossprofit_margin", "debt_to_assets"]
    frames = []
    for instrument in instruments:
        try:
            df = _pro_call(pro, "fina_indicator", ts_code=instrument, start_date=start_date, end_date=end_date)
        except Exception as exc:
            if _is_permission_error(exc):
                print(f"skip fina_indicator: TuShare token has no permission: {exc}")
                return pd.DataFrame()
            print(f"skip fina_indicator {instrument}: {exc}")
            continue
        if df.empty:
            continue
        rows = []
        for _, row in df.iterrows():
            report_period = yyyymmdd_to_iso(row.get("end_date"))
            announcement_date = yyyymmdd_to_iso(row.get("ann_date")) or report_period
            for metric in metric_cols:
                if metric not in df.columns or pd.isna(row.get(metric)):
                    continue
                rows.append(
                    {
                        "instrument": normalize_instrument(row.get("ts_code")) or instrument,
                        "source_symbol": row.get("ts_code"),
                        "report_period": report_period,
                        "statement_type": "fina_indicator",
                        "announcement_date": announcement_date,
                        "fiscal_year": int(str(report_period)[:4]) if report_period else None,
                        "fiscal_quarter": _quarter(report_period),
                        "metric_name": metric,
                        "metric_value": row.get(metric),
                        "currency": "CNY",
                    }
                )
        if rows:
            frames.append(pd.DataFrame(rows))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def collect_valuation_daily(pro, start_date: str, end_date: str) -> pd.DataFrame:
    metric_cols = ["turnover_rate", "turnover_rate_f", "volume_ratio", "pe", "pe_ttm", "pb", "ps", "ps_ttm", "dv_ratio", "dv_ttm"]
    frames = []
    for trade_date in _date_range_yyyymmdd(start_date, end_date):
        try:
            df = _pro_call(pro, "daily_basic", trade_date=trade_date)
        except Exception as exc:
            if _is_permission_error(exc):
                print(f"skip daily_basic: TuShare token has no permission: {exc}")
                return pd.DataFrame()
            print(f"skip daily_basic {trade_date}: {exc}")
            continue
        if df.empty:
            continue
        rows = []
        for _, row in df.iterrows():
            instrument = normalize_instrument(row.get("ts_code"))
            if not instrument:
                continue
            iso_date = yyyymmdd_to_iso(row.get("trade_date"))
            for metric in metric_cols:
                if metric not in df.columns or pd.isna(row.get(metric)):
                    continue
                rows.append(
                    {
                        "instrument": instrument,
                        "source_symbol": row.get("ts_code"),
                        "report_period": iso_date,
                        "statement_type": "daily_basic",
                        "announcement_date": iso_date,
                        "fiscal_year": int(iso_date[:4]) if iso_date else None,
                        "fiscal_quarter": _quarter(iso_date),
                        "metric_name": metric,
                        "metric_value": row.get(metric),
                        "currency": "CNY",
                    }
                )
        if rows:
            frames.append(pd.DataFrame(rows))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def collect_dividend(pro, instruments: Iterable[str], start_date: str, end_date: str) -> pd.DataFrame:
    frames = []
    for instrument in instruments:
        try:
            df = _pro_call(pro, "dividend", ts_code=instrument)
        except Exception as exc:
            print(f"skip dividend {instrument}: {exc}")
            continue
        if df.empty:
            continue
        df = df.copy()
        df["announcement_date"] = df.get("ann_date", pd.Series(dtype=object)).map(yyyymmdd_to_iso)
        start_iso, end_iso = yyyymmdd_to_iso(start_date), yyyymmdd_to_iso(end_date)
        df = df[(df["announcement_date"] >= start_iso) & (df["announcement_date"] <= end_iso)]
        if df.empty:
            continue
        out = pd.DataFrame(
            {
                "instrument": [instrument] * len(df),
                "source_symbol": df.get("ts_code", instrument),
                "plan_id": df.get("div_proc", pd.Series([None] * len(df))).fillna("").astype(str) + "_" + df.index.astype(str),
                "announcement_date": df["announcement_date"],
                "record_date": df.get("record_date", pd.Series([None] * len(df))).map(yyyymmdd_to_iso),
                "ex_dividend_date": df.get("ex_date", pd.Series([None] * len(df))).map(yyyymmdd_to_iso),
                "payment_date": df.get("pay_date", pd.Series([None] * len(df))).map(yyyymmdd_to_iso),
                "dividend_cash": _num(df.get("cash_div_tax", df.get("cash_div", pd.NA))),
                "bonus_share_ratio": _num(df.get("stk_bo_rate", pd.NA)),
                "transfer_share_ratio": _num(df.get("stk_co_rate", pd.NA)),
            }
        )
        frames.append(out)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


@dataclass(frozen=True)
class RawOutput:
    df: pd.DataFrame
    endpoint: str


def collect_stock_basic_industry(pro) -> pd.DataFrame:
    base = pro.stock_basic(exchange="", list_status="L", fields="ts_code,symbol,name,industry,list_date")
    return pd.DataFrame(
        {
            "instrument": base["ts_code"].map(normalize_instrument),
            "source_symbol": base["ts_code"],
            "industry_standard": "TuShare_stock_basic",
            "industry_level": "L1",
            "industry_code": None,
            "industry_name": base.get("industry"),
            "effective_date": base.get("list_date", pd.Series([None] * len(base))).map(yyyymmdd_to_iso),
            "announcement_date": base.get("list_date", pd.Series([None] * len(base))).map(yyyymmdd_to_iso),
        }
    ).dropna(subset=["instrument"])


def collect_industry(pro, *, prefer_index_member: bool = True) -> RawOutput:
    if not prefer_index_member:
        try:
            return RawOutput(collect_stock_basic_industry(pro), "stock_basic")
        except Exception as exc:
            print(f"skip industry stock_basic fallback: {exc}")
            return RawOutput(pd.DataFrame(), "stock_basic")

    try:
        df = _pro_call(pro, "index_member_all", src="SW2021")
    except Exception as exc:
        if _is_permission_error(exc):
            print(f"fallback industry from stock_basic because index_member_all has no permission: {exc}")
        else:
            print(f"fallback industry from stock_basic because index_member_all failed: {exc}")
        try:
            return RawOutput(collect_stock_basic_industry(pro), "stock_basic")
        except Exception as fallback_exc:
            print(f"skip industry stock_basic fallback: {fallback_exc}")
            return RawOutput(pd.DataFrame(), "stock_basic")

    if df.empty:
        return RawOutput(pd.DataFrame(), "index_member_all")
    ts_col = "ts_code" if "ts_code" in df.columns else "con_code"
    out = pd.DataFrame(
        {
            "instrument": df[ts_col].map(normalize_instrument),
            "source_symbol": df[ts_col],
            "industry_standard": "Shenwan_Level_1",
            "industry_level": "L1",
            "industry_code": df.get("l1_code", df.get("index_code", pd.Series([None] * len(df)))),
            "industry_name": df.get("l1_name", df.get("index_name", pd.Series([None] * len(df)))),
            "effective_date": df.get("in_date", pd.Series([None] * len(df))).map(yyyymmdd_to_iso),
            "announcement_date": df.get("in_date", pd.Series([None] * len(df))).map(yyyymmdd_to_iso),
        }
    )
    return RawOutput(out.dropna(subset=["instrument"]), "index_member_all")


def _quarter(iso_date: str | None) -> int | None:
    if not iso_date:
        return None
    month = int(iso_date[5:7])
    return (month - 1) // 3 + 1


def _date_range_yyyymmdd(start_date: str, end_date: str):
    dates = pd.date_range(yyyymmdd_to_iso(start_date), yyyymmdd_to_iso(end_date), freq="D")
    for item in dates:
        yield item.strftime("%Y%m%d")


def main() -> None:
    parser = argparse.ArgumentParser(description="Task B: collect raw fundamentals/dividends/industry from TuShare")
    parser.add_argument("--start-date", required=True, help="YYYY-MM-DD or YYYYMMDD")
    parser.add_argument("--end-date", required=True, help="YYYY-MM-DD or YYYYMMDD")
    parser.add_argument("--ingest-date", default=None, help="YYYY-MM-DD; defaults to end date")
    parser.add_argument("--tushare-token", default=os.environ.get("TUSHARE_TOKEN"))
    parser.add_argument("--hdfs-root", default="/quant/v1")
    parser.add_argument("--local-staging-root", default="data/staging")
    parser.add_argument("--no-hdfs", action="store_true")
    parser.add_argument("--limit", type=int, default=None, help="development-only stock limit")
    parser.add_argument(
        "--permission-mode",
        choices=["full", "restricted"],
        default=os.environ.get("TUSHARE_PERMISSION_MODE", "full"),
        help="restricted skips TuShare interfaces that are commonly unavailable on daily-only tokens",
    )
    args = parser.parse_args()

    if not args.tushare_token:
        raise SystemExit("TUSHARE_TOKEN is required for task B")

    ts = _import_tushare()
    pro = ts.pro_api(args.tushare_token)
    start_date = iso_to_yyyymmdd(yyyymmdd_to_iso(args.start_date) or args.start_date)
    end_date = iso_to_yyyymmdd(yyyymmdd_to_iso(args.end_date) or args.end_date)
    ingest_date = yyyymmdd_to_iso(args.ingest_date) or yyyymmdd_to_iso(end_date)
    batch_id = new_batch_id("task_b_fundamental_raw")

    instruments = [] if args.permission_mode == "restricted" else _stock_universe(pro, args.limit)
    if args.permission_mode == "restricted":
        print("restricted TuShare permission mode: skip raw.financials and raw.dividend")
        financials = pd.DataFrame()
        dividend = pd.DataFrame()
        industry = collect_industry(pro, prefer_index_member=False)
    else:
        financials = pd.concat(
            [
                collect_financial_indicators(pro, instruments, start_date, end_date),
                collect_valuation_daily(pro, start_date, end_date),
            ],
            ignore_index=True,
        )
        dividend = collect_dividend(pro, instruments, start_date, end_date)
        industry = collect_industry(pro)

    outputs = {
        "financials": (financials, "fina_indicator,daily_basic"),
        "dividend": (dividend, "dividend"),
        "industry": (industry.df, industry.endpoint),
    }

    for table, (df, endpoint) in outputs.items():
        if df.empty:
            print(f"skip raw.{table}: empty result")
            continue
        audited = add_audit_columns(
            df,
            source_system="TuShare",
            source_endpoint=endpoint,
            ingest_date=ingest_date,
            ingest_batch_id=batch_id,
        )
        path = write_raw_parquet(
            audited,
            table_name=table,
            ingest_date=ingest_date,
            ingest_batch_id=batch_id,
            hdfs_root=args.hdfs_root,
            local_staging_root=args.local_staging_root,
            write_hdfs=not args.no_hdfs,
        )
        print(f"wrote raw.{table}: rows={len(audited)} local={path}")


if __name__ == "__main__":
    main()
