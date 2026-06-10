from __future__ import annotations

import argparse
import os
import re
import time
from typing import Iterable

import pandas as pd

from quant_pipeline.common.ids import (
    ak_symbol_from_instrument,
    iso_to_yyyymmdd,
    new_batch_id,
    normalize_instrument,
    plain_symbol_from_instrument,
    yyyymmdd_to_iso,
)
from quant_pipeline.common.raw_io import add_audit_columns, write_raw_parquet


def _import_akshare():
    try:
        import akshare as ak
    except ImportError as exc:
        raise SystemExit("Missing dependency: install requirements.txt before running task A") from exc
    return ak


def _import_tushare():
    try:
        import tushare as ts
    except ImportError as exc:
        raise SystemExit("Missing dependency: install requirements.txt before using TuShare market fallback") from exc
    return ts


def _num(value):
    return pd.to_numeric(value, errors="coerce")


def _stock_universe(ak, limit: int | None = None) -> list[str]:
    for fn_name in ["stock_info_a_code_name", "stock_zh_a_spot_em"]:
        fn = getattr(ak, fn_name, None)
        if fn is None:
            continue
        df = fn()
        code_col = "code" if "code" in df.columns else "代码"
        if code_col not in df.columns:
            continue
        instruments = [normalize_instrument(code) for code in df[code_col].tolist()]
        instruments = [item for item in instruments if item]
        instruments = sorted(set(instruments))
        return instruments[:limit] if limit else instruments
    raise RuntimeError("No supported AKShare stock universe endpoint found")


def collect_stock_daily(ak, instruments: Iterable[str], start_date: str, end_date: str) -> pd.DataFrame:
    frames = []
    for instrument in instruments:
        symbol = plain_symbol_from_instrument(instrument)
        df = ak.stock_zh_a_hist(symbol=symbol, period="daily", start_date=start_date, end_date=end_date, adjust="")
        if df.empty:
            continue
        out = pd.DataFrame(
            {
                "trade_date": df["日期"].map(yyyymmdd_to_iso),
                "instrument": instrument,
                "source_symbol": symbol,
                "open": _num(df["开盘"]),
                "high": _num(df["最高"]),
                "low": _num(df["最低"]),
                "close": _num(df["收盘"]),
                "pre_close": _num(df.get("昨收", pd.NA)),
                "volume": _num(df["成交量"]),
                "amount": _num(df["成交额"]),
            }
        )
        frames.append(out)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def collect_stock_daily_tushare(
    token: str,
    instruments: Iterable[str],
    start_date: str,
    end_date: str,
    *,
    timeout: int = 60,
    retries: int = 3,
) -> pd.DataFrame:
    pro = _import_tushare().pro_api(token, timeout=timeout)
    wanted = set(instruments)
    frames = []
    for trade_date in pd.date_range(yyyymmdd_to_iso(start_date), yyyymmdd_to_iso(end_date), freq="D"):
        ymd = trade_date.strftime("%Y%m%d")
        last_error = None
        for attempt in range(1, retries + 1):
            try:
                df = pro.daily(trade_date=ymd)
                break
            except Exception as exc:
                last_error = exc
                print(f"retry TuShare daily {ymd}: attempt={attempt}/{retries} error={exc}")
                if attempt < retries:
                    time.sleep(2 * attempt)
        else:
            raise RuntimeError(f"TuShare daily failed after {retries} attempts for {ymd}") from last_error
        if df.empty:
            continue
        df = df.copy()
        df["instrument"] = df["ts_code"].map(normalize_instrument)
        if wanted:
            df = df[df["instrument"].isin(wanted)]
        if df.empty:
            continue
        frames.append(
            pd.DataFrame(
                {
                    "trade_date": df["trade_date"].map(yyyymmdd_to_iso),
                    "instrument": df["instrument"],
                    "source_symbol": df["ts_code"],
                    "open": _num(df["open"]),
                    "high": _num(df["high"]),
                    "low": _num(df["low"]),
                    "close": _num(df["close"]),
                    "pre_close": _num(df["pre_close"]),
                    "volume": _num(df["vol"]),
                    "amount": _num(df["amount"]),
                }
            ).dropna(subset=["trade_date", "instrument"])
        )
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def collect_index_daily(ak, index_symbols: Iterable[str], start_date: str, end_date: str) -> pd.DataFrame:
    frames = []
    start_iso, end_iso = yyyymmdd_to_iso(start_date), yyyymmdd_to_iso(end_date)
    for index_code in index_symbols:
        source_symbol = ak_symbol_from_instrument(index_code)
        try:
            df = ak.stock_zh_index_daily_em(symbol=source_symbol)
            endpoint = "stock_zh_index_daily_em"
        except Exception as exc:
            print(f"fallback index_daily {index_code} to stock_zh_index_daily because EM failed: {exc}")
            df = ak.stock_zh_index_daily(symbol=source_symbol)
            endpoint = "stock_zh_index_daily"
        if df.empty:
            continue
        date_col = "date" if "date" in df.columns else "日期"
        df = df.copy()
        df["trade_date"] = df[date_col].map(yyyymmdd_to_iso)
        df = df[(df["trade_date"] >= start_iso) & (df["trade_date"] <= end_iso)]
        if df.empty:
            continue
        out = pd.DataFrame(
            {
                "trade_date": df["trade_date"],
                "index_code": index_code,
                "source_symbol": source_symbol,
                "open": _num(df.get("open", df.get("开盘"))),
                "high": _num(df.get("high", df.get("最高"))),
                "low": _num(df.get("low", df.get("最低"))),
                "close": _num(df.get("close", df.get("收盘"))),
                "pre_close": _num(df.get("pre_close", pd.NA)),
                "volume": _num(df.get("volume", df.get("成交量", pd.NA))),
                "amount": _num(df.get("amount", df.get("成交额", pd.NA))),
                "source_endpoint_override": endpoint,
            }
        )
        frames.append(out)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def collect_adjust_factor(ak, instruments: Iterable[str], start_date: str, end_date: str) -> pd.DataFrame:
    frames = []
    start_iso, end_iso = yyyymmdd_to_iso(start_date), yyyymmdd_to_iso(end_date)
    for instrument in instruments:
        source_symbol = ak_symbol_from_instrument(instrument)
        df = ak.stock_zh_a_daily(symbol=source_symbol, adjust="qfq-factor")
        if df.empty:
            continue
        df = df.reset_index()
        date_col = "date" if "date" in df.columns else df.columns[0]
        factor_col = "qfq_factor" if "qfq_factor" in df.columns else "hfq_factor" if "hfq_factor" in df.columns else None
        if factor_col is None:
            continue
        df["trade_date"] = df[date_col].map(yyyymmdd_to_iso)
        df = df[(df["trade_date"] >= start_iso) & (df["trade_date"] <= end_iso)]
        if df.empty:
            continue
        out = pd.DataFrame(
            {
                "trade_date": df["trade_date"],
                "instrument": instrument,
                "source_symbol": source_symbol,
                "adj_factor": _num(df[factor_col]),
            }
        )
        frames.append(out)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def collect_listing_dates(ak, allow_partial: bool = False) -> dict[str, str]:
    sources = [
        ("SSE main board", ak.stock_info_sh_name_code, {"symbol": "主板A股"}, "证券代码", "上市日期"),
        ("SSE STAR market", ak.stock_info_sh_name_code, {"symbol": "科创板"}, "证券代码", "上市日期"),
        ("SZSE A shares", ak.stock_info_sz_name_code, {"symbol": "A股列表"}, "A股代码", "A股上市日期"),
    ]
    listing_dates = {}
    for source_name, fetch, kwargs, code_col, date_col in sources:
        try:
            df = fetch(**kwargs)
        except Exception as exc:
            if not allow_partial:
                raise
            print(f"skip {source_name} listing dates because endpoint failed: {exc}")
            continue
        if df.empty or code_col not in df.columns or date_col not in df.columns:
            if not allow_partial:
                raise RuntimeError(
                    f"{source_name} listing dates missing required columns: "
                    f"{code_col}, {date_col}; available={list(df.columns)}"
                )
            continue
        normalized_dates = pd.to_datetime(df[date_col], errors="coerce").dt.strftime("%Y-%m-%d")
        for code, listing_date in zip(df[code_col], normalized_dates):
            instrument = normalize_instrument(code)
            if instrument and pd.notna(listing_date):
                listing_dates[instrument] = listing_date
    return listing_dates


def is_st_name(value: object) -> bool:
    name = str(value or "").strip().upper()
    return re.match(r"^(?:S\*?ST|\*?ST)(?![A-Z])", name) is not None


def collect_trading_status(ak, trade_date: str, instruments: Iterable[str], allow_partial: bool = False) -> pd.DataFrame:
    ymd = iso_to_yyyymmdd(yyyymmdd_to_iso(trade_date) or trade_date)
    code_col = "代码"
    name_col = "名称"
    listing_dates = collect_listing_dates(ak, allow_partial)
    rows = []
    try:
        spot = ak.stock_zh_a_spot_em()
        if code_col in spot.columns:
            for _, row in spot.iterrows():
                instrument = normalize_instrument(row.get(code_col))
                if not instrument:
                    continue
                name = str(row.get(name_col, ""))
                rows.append(
                    {
                        "trade_date": yyyymmdd_to_iso(ymd),
                        "instrument": instrument,
                        "source_symbol": str(row.get(code_col)),
                        "is_st": is_st_name(name),
                        "is_suspended": False,
                        "suspension_reason": None,
                        "listing_date": listing_dates.get(instrument),
                        "delisting_date": None,
                    }
                )
    except Exception:
        if not allow_partial:
            raise
        rows = [
            {
                "trade_date": yyyymmdd_to_iso(ymd),
                "instrument": instrument,
                "source_symbol": plain_symbol_from_instrument(instrument),
                "is_st": None,
                "is_suspended": None,
                "suspension_reason": "status_endpoint_unavailable",
                "listing_date": listing_dates.get(instrument),
                "delisting_date": None,
            }
            for instrument in instruments
        ]

    suspended_map = {}
    try:
        suspended = ak.stock_tfp_em(date=ymd)
        if not suspended.empty and code_col in suspended.columns:
            for _, row in suspended.iterrows():
                instrument = normalize_instrument(row.get(code_col))
                if instrument:
                    suspended_map[instrument] = row.get("停牌原因")
    except Exception:
        if not allow_partial:
            raise

    for row in rows:
        reason = suspended_map.get(row["instrument"])
        if reason is not None:
            row["is_suspended"] = True
            row["suspension_reason"] = reason
    return pd.DataFrame(rows)


def collect_trading_calendar(ak) -> pd.DataFrame:
    df = ak.tool_trade_date_hist_sina()
    out = pd.DataFrame(
        {
            "calendar_date": df["trade_date"].map(yyyymmdd_to_iso),
            "exchange": "A_SHARE",
            "is_trading_day": True,
        }
    ).dropna(subset=["calendar_date"])
    out = out.sort_values("calendar_date")
    out["previous_trade_date"] = out["calendar_date"].shift(1)
    out["next_trade_date"] = out["calendar_date"].shift(-1)
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description="Task A: collect raw market data from AKShare")
    parser.add_argument("--start-date", required=True, help="YYYY-MM-DD or YYYYMMDD")
    parser.add_argument("--end-date", required=True, help="YYYY-MM-DD or YYYYMMDD")
    parser.add_argument("--ingest-date", default=None, help="YYYY-MM-DD; defaults to end date")
    parser.add_argument("--hdfs-root", default="/quant/v1")
    parser.add_argument("--local-staging-root", default="data/staging")
    parser.add_argument("--no-hdfs", action="store_true")
    parser.add_argument("--limit", type=int, default=None, help="development-only stock limit")
    parser.add_argument("--index-code", action="append", default=["000300.SH", "000905.SH"])
    parser.add_argument("--allow-partial-status", action="store_true", help="write conservative status rows if AKShare status endpoints are unavailable")
    parser.add_argument("--tushare-token", default=os.environ.get("TUSHARE_TOKEN"), help="used as stock_daily fallback when AKShare Eastmoney endpoint is unavailable")
    parser.add_argument("--tushare-timeout", type=int, default=int(os.environ.get("TUSHARE_TIMEOUT", "60")))
    parser.add_argument("--tushare-retries", type=int, default=int(os.environ.get("TUSHARE_RETRIES", "3")))
    parser.add_argument(
        "--stock-daily-source",
        choices=["auto", "akshare", "tushare"],
        default=os.environ.get("MARKET_STOCK_DAILY_SOURCE", "auto"),
        help="use tushare to avoid slow AKShare Eastmoney timeouts when the token has daily permission",
    )
    args = parser.parse_args()

    ak = _import_akshare()
    start_date = iso_to_yyyymmdd(yyyymmdd_to_iso(args.start_date) or args.start_date)
    end_date = iso_to_yyyymmdd(yyyymmdd_to_iso(args.end_date) or args.end_date)
    ingest_date = yyyymmdd_to_iso(args.ingest_date) or yyyymmdd_to_iso(end_date)
    batch_id = new_batch_id("task_a_market_raw")

    instruments = _stock_universe(ak, args.limit)
    stock_daily_endpoint = "stock_zh_a_hist"
    if args.stock_daily_source == "tushare":
        if not args.tushare_token:
            raise SystemExit("--stock-daily-source tushare requires --tushare-token or TUSHARE_TOKEN")
        stock_daily = collect_stock_daily_tushare(
            args.tushare_token,
            instruments,
            start_date,
            end_date,
            timeout=args.tushare_timeout,
            retries=args.tushare_retries,
        )
        stock_daily_endpoint = "daily"
    else:
        try:
            stock_daily = collect_stock_daily(ak, instruments, start_date, end_date)
        except Exception as exc:
            if args.stock_daily_source == "akshare" or not args.tushare_token:
                raise
            print(f"fallback stock_daily to TuShare daily because AKShare stock_zh_a_hist failed: {exc}")
            stock_daily = collect_stock_daily_tushare(
                args.tushare_token,
                instruments,
                start_date,
                end_date,
                timeout=args.tushare_timeout,
                retries=args.tushare_retries,
            )
            stock_daily_endpoint = "daily"

    index_daily = collect_index_daily(ak, args.index_code, start_date, end_date)
    index_daily_endpoint = "stock_zh_index_daily"
    if not index_daily.empty and "source_endpoint_override" in index_daily.columns:
        endpoints = sorted(index_daily["source_endpoint_override"].dropna().unique().tolist())
        index_daily_endpoint = ",".join(endpoints) if endpoints else index_daily_endpoint
        index_daily = index_daily.drop(columns=["source_endpoint_override"])

    outputs = {
        "stock_daily": (stock_daily, stock_daily_endpoint, "TuShare" if stock_daily_endpoint == "daily" else "AKShare"),
        "index_daily": (index_daily, index_daily_endpoint, "AKShare"),
        "adjust_factor": (collect_adjust_factor(ak, instruments, start_date, end_date), "stock_zh_a_daily:qfq-factor"),
        "trading_status": (collect_trading_status(ak, end_date, instruments, args.allow_partial_status), "stock_tfp_em"),
        "trading_calendar": (collect_trading_calendar(ak), "tool_trade_date_hist_sina"),
    }

    for table, output in outputs.items():
        if len(output) == 2:
            df, endpoint = output
            source_system = "AKShare"
        else:
            df, endpoint, source_system = output
        if df.empty:
            print(f"skip raw.{table}: empty result")
            continue
        audited = add_audit_columns(
            df,
            source_system=source_system,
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
