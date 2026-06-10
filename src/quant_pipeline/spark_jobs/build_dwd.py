from __future__ import annotations

import argparse

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from quant_pipeline.common.ids import new_batch_id
from quant_pipeline.common.spark import get_spark, path

PRICE_COLS = ["open", "high", "low", "close", "pre_close"]
NEW_LISTING_THRESHOLD_TRADING_DAYS = 60
LONG_SUSPENSION_THRESHOLD_DAYS = 20

ODS_FINANCIALS_SCHEMA = StructType(
    [
        StructField("instrument", StringType(), True),
        StructField("source_symbol", StringType(), True),
        StructField("report_period", DateType(), True),
        StructField("statement_type", StringType(), True),
        StructField("announcement_date", DateType(), True),
        StructField("fiscal_year", IntegerType(), True),
        StructField("fiscal_quarter", IntegerType(), True),
        StructField("metric_name", StringType(), True),
        StructField("metric_value", DecimalType(28, 8), True),
        StructField("currency", StringType(), True),
        StructField("source_system", StringType(), True),
        StructField("source_endpoint", StringType(), True),
        StructField("source_ingest_date", DateType(), True),
        StructField("source_ingest_batch_id", StringType(), True),
        StructField("raw_payload_hash", StringType(), True),
        StructField("created_batch_id", StringType(), True),
        StructField("created_ts", TimestampType(), True),
        StructField("ingest_date", DateType(), True),
    ]
)

ODS_DIVIDEND_SCHEMA = StructType(
    [
        StructField("instrument", StringType(), True),
        StructField("source_symbol", StringType(), True),
        StructField("plan_id", StringType(), True),
        StructField("announcement_date", DateType(), True),
        StructField("record_date", DateType(), True),
        StructField("ex_dividend_date", DateType(), True),
        StructField("payment_date", DateType(), True),
        StructField("dividend_cash", DecimalType(28, 8), True),
        StructField("bonus_share_ratio", DecimalType(28, 8), True),
        StructField("transfer_share_ratio", DecimalType(28, 8), True),
        StructField("source_system", StringType(), True),
        StructField("source_endpoint", StringType(), True),
        StructField("source_ingest_date", DateType(), True),
        StructField("source_ingest_batch_id", StringType(), True),
        StructField("raw_payload_hash", StringType(), True),
        StructField("created_batch_id", StringType(), True),
        StructField("created_ts", TimestampType(), True),
        StructField("ingest_date", DateType(), True),
    ]
)

ODS_INDUSTRY_SCHEMA = StructType(
    [
        StructField("instrument", StringType(), True),
        StructField("source_symbol", StringType(), True),
        StructField("industry_standard", StringType(), True),
        StructField("industry_level", StringType(), True),
        StructField("industry_code", StringType(), True),
        StructField("industry_name", StringType(), True),
        StructField("effective_date", DateType(), True),
        StructField("announcement_date", DateType(), True),
        StructField("source_system", StringType(), True),
        StructField("source_endpoint", StringType(), True),
        StructField("source_ingest_date", DateType(), True),
        StructField("source_ingest_batch_id", StringType(), True),
        StructField("raw_payload_hash", StringType(), True),
        StructField("created_batch_id", StringType(), True),
        StructField("created_ts", TimestampType(), True),
        StructField("ingest_date", DateType(), True),
    ]
)

FUNDAMENTAL_PIT_SCHEMA = StructType(
    [
        StructField("trade_date", DateType(), True),
        StructField("instrument", StringType(), True),
        StructField("roe", DecimalType(28, 8), True),
        StructField("net_profit_yoy", DecimalType(28, 8), True),
        StructField("pe_ttm", DecimalType(28, 8), True),
        StructField("pb", DecimalType(28, 8), True),
        StructField("turnover_rate", DecimalType(28, 8), True),
        StructField("report_period", DateType(), True),
        StructField("announcement_date", DateType(), True),
        StructField("availability_date", DateType(), True),
        StructField("source_system", StringType(), True),
        StructField("created_batch_id", StringType(), True),
        StructField("created_ts", TimestampType(), True),
    ]
)

DIVIDEND_PIT_SCHEMA = StructType(
    [
        StructField("instrument", StringType(), True),
        StructField("announcement_date", DateType(), True),
        StructField("availability_date", DateType(), True),
        StructField("record_date", DateType(), True),
        StructField("ex_dividend_date", DateType(), True),
        StructField("payment_date", DateType(), True),
        StructField("dividend_cash", DecimalType(28, 8), True),
        StructField("bonus_share_ratio", DecimalType(28, 8), True),
        StructField("transfer_share_ratio", DecimalType(28, 8), True),
        StructField("source_system", StringType(), True),
        StructField("created_batch_id", StringType(), True),
        StructField("created_ts", TimestampType(), True),
        StructField("trade_date", DateType(), True),
    ]
)

INDUSTRY_PIT_SCHEMA = StructType(
    [
        StructField("instrument", StringType(), True),
        StructField("industry_standard", StringType(), True),
        StructField("industry_level", StringType(), True),
        StructField("industry_code", StringType(), True),
        StructField("industry_name", StringType(), True),
        StructField("effective_date", DateType(), True),
        StructField("announcement_date", DateType(), True),
        StructField("availability_date", DateType(), True),
        StructField("source_system", StringType(), True),
        StructField("created_batch_id", StringType(), True),
        StructField("created_ts", TimestampType(), True),
        StructField("trade_date", DateType(), True),
    ]
)


def read_parquet(spark, table_path: str):
    return spark.read.parquet(table_path)


def path_exists(spark, table_path: str) -> bool:
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    fs = spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)
    return fs.exists(spark.sparkContext._jvm.org.apache.hadoop.fs.Path(table_path))


def read_optional_parquet(spark, table_path: str, schema: StructType):
    if not path_exists(spark, table_path):
        return spark.createDataFrame([], schema)
    return spark.read.schema(schema).parquet(table_path)


def latest_by(df, keys):
    order_cols = []
    for col in ["created_ts", "source_ingest_date", "source_ingest_batch_id", "created_batch_id"]:
        if col in df.columns:
            order_cols.append(F.col(col).desc_nulls_last())
    if not order_cols:
        order_cols = [F.lit(1)]
    window = Window.partitionBy(*keys).orderBy(*order_cols)
    return df.withColumn("_rn", F.row_number().over(window)).where(F.col("_rn") == 1).drop("_rn")


def write_partitioned(df, target_path: str, partition_col: str = "trade_date") -> None:
    writer = df.write.mode("overwrite").format("parquet")
    if df.limit(1).count() == 0:
        writer.save(target_path)
    else:
        writer.partitionBy(partition_col).save(target_path)


def require_valid_keys(df, keys: list[str], table_name: str) -> None:
    null_count = df.where(" OR ".join([f"{key} IS NULL" for key in keys])).limit(1).count()
    if null_count:
        raise ValueError(f"{table_name} has null required keys: {keys}")
    duplicate_count = df.groupBy(*keys).count().where(F.col("count") > 1).limit(1).count()
    if duplicate_count:
        raise ValueError(f"{table_name} has duplicate keys: {keys}")


def build_trade_calendar(spark, hdfs_root: str, batch_id: str):
    ods = read_parquet(spark, path(hdfs_root, "ods", "trading_calendar"))
    return (
        latest_by(ods, ["calendar_date", "exchange"])
        .select(
            F.to_date("calendar_date").alias("calendar_date"),
            "exchange",
            F.col("is_trading_day").cast("boolean"),
            F.to_date("previous_trade_date").alias("previous_trade_date"),
            F.to_date("next_trade_date").alias("next_trade_date"),
            "source_system",
        )
        .withColumn("created_batch_id", F.lit(batch_id))
        .withColumn("created_ts", F.current_timestamp())
    )


def calendar_with_index(calendar):
    # A-share v1 uses one canonical market calendar; keep an explicit partition
    # so Spark does not treat the window as an accidental global operation.
    w = Window.partitionBy("_calendar_scope").orderBy("calendar_date")
    return (
        calendar.where(F.col("is_trading_day"))
        .select("calendar_date")
        .distinct()
        .withColumn("_calendar_scope", F.lit("A_SHARE"))
        .withColumn("trade_day_index", F.row_number().over(w))
        .drop("_calendar_scope")
    )


def next_trading_day(events, calendar_index, date_col: str, output_col: str = "availability_date"):
    cal = calendar_index.select(F.col("calendar_date").alias("_calendar_date"))
    joined = events.join(cal, F.col("_calendar_date") > F.col(date_col), "left")
    keys = [col for col in events.columns]
    return joined.groupBy(*keys).agg(F.min("_calendar_date").alias(output_col))


def build_stock_daily_clean(spark, hdfs_root: str, batch_id: str):
    stock = latest_by(read_parquet(spark, path(hdfs_root, "ods", "stock_daily")), ["trade_date", "instrument"])
    factors = latest_by(read_parquet(spark, path(hdfs_root, "ods", "adjust_factor")), ["trade_date", "instrument"])

    factor_points = factors.select(
        F.to_date("trade_date").alias("trade_date"),
        "instrument",
        F.col("adj_factor").cast("decimal(24,10)").alias("factor_point"),
    )
    joined = stock.select(
        F.to_date("trade_date").alias("trade_date"),
        "instrument",
        *[F.col(c).cast("decimal(18,6)").alias(c) for c in PRICE_COLS],
        F.col("volume").cast("decimal(24,6)").alias("volume"),
        F.col("amount").cast("decimal(24,6)").alias("amount"),
        "source_system",
    ).join(factor_points, ["trade_date", "instrument"], "left")

    w = Window.partitionBy("instrument").orderBy("trade_date").rowsBetween(Window.unboundedPreceding, 0)
    joined = joined.withColumn("adj_factor", F.last("factor_point", ignorenulls=True).over(w)).drop("factor_point")
    joined = joined.withColumn("adj_factor", F.coalesce(F.col("adj_factor"), F.lit(1).cast("decimal(24,10)")))

    for col in PRICE_COLS:
        joined = joined.withColumn(f"{col}_fwd_adj", (F.col(col) * F.col("adj_factor")).cast("decimal(18,6)"))

    return (
        joined.withColumn("adjustment_type", F.lit("forward_adjusted_qfq_factor_multiply"))
        .withColumn("created_batch_id", F.lit(batch_id))
        .withColumn("created_ts", F.current_timestamp())
        .select(
            "instrument",
            "open",
            "high",
            "low",
            "close",
            "pre_close",
            "volume",
            "amount",
            "adj_factor",
            "open_fwd_adj",
            "high_fwd_adj",
            "low_fwd_adj",
            "close_fwd_adj",
            "pre_close_fwd_adj",
            "adjustment_type",
            "source_system",
            "created_batch_id",
            "created_ts",
            "trade_date",
        )
    )


def build_index_daily_clean(spark, hdfs_root: str, batch_id: str):
    index = latest_by(read_parquet(spark, path(hdfs_root, "ods", "index_daily")), ["trade_date", "index_code"])
    return (
        index.select(
            "index_code",
            F.col("open").cast("decimal(18,6)").alias("open"),
            F.col("high").cast("decimal(18,6)").alias("high"),
            F.col("low").cast("decimal(18,6)").alias("low"),
            F.col("close").cast("decimal(18,6)").alias("close"),
            F.col("pre_close").cast("decimal(18,6)").alias("pre_close"),
            F.col("volume").cast("decimal(24,6)").alias("volume"),
            F.col("amount").cast("decimal(24,6)").alias("amount"),
            "source_system",
            F.to_date("trade_date").alias("trade_date"),
        )
        .withColumn("created_batch_id", F.lit(batch_id))
        .withColumn("created_ts", F.current_timestamp())
    )


def build_instrument_status_daily(spark, hdfs_root: str, calendar, batch_id: str):
    stock_dates = read_parquet(spark, path(hdfs_root, "ods", "stock_daily")).select(
        F.to_date("trade_date").alias("trade_date"), "instrument", "source_system"
    ).distinct()
    status = latest_by(read_parquet(spark, path(hdfs_root, "ods", "trading_status")), ["trade_date", "instrument"]).select(
        F.to_date("trade_date").alias("trade_date"),
        "instrument",
        F.col("is_st").cast("boolean").alias("is_st_raw"),
        F.col("is_suspended").cast("boolean").alias("is_suspended_raw"),
        "suspension_reason",
        F.to_date("listing_date").alias("listing_date"),
        F.to_date("delisting_date").alias("delisting_date"),
    )
    cal_idx = calendar_with_index(calendar)
    trade_idx = cal_idx.select(F.col("calendar_date").alias("trade_date"), F.col("trade_day_index").alias("trade_idx"))
    listing_idx = cal_idx.select(F.col("calendar_date").alias("listing_date"), F.col("trade_day_index").alias("listing_idx"))

    joined = stock_dates.join(status, ["trade_date", "instrument"], "left").join(trade_idx, "trade_date", "left").join(listing_idx, "listing_date", "left")
    return (
        joined.withColumn("is_st", F.coalesce(F.col("is_st_raw"), F.lit(False)))
        .withColumn("is_suspended", F.coalesce(F.col("is_suspended_raw"), F.lit(False)))
        .withColumn("listing_age_trading_days", F.when(F.col("listing_idx").isNotNull(), F.col("trade_idx") - F.col("listing_idx") + F.lit(1)).cast("int"))
        .withColumn("is_new_listing", F.when(F.col("listing_age_trading_days").isNull(), F.lit(None).cast("boolean")).otherwise(F.col("listing_age_trading_days") < F.lit(NEW_LISTING_THRESHOLD_TRADING_DAYS)))
        .withColumn("is_long_suspended", F.lit(False))
        .withColumn(
            "is_trade_eligible",
            (~F.col("is_st"))
            & (~F.col("is_suspended"))
            & (~F.col("is_long_suspended"))
            & (F.coalesce(~F.col("is_new_listing"), F.lit(False))),
        )
        .withColumn("created_batch_id", F.lit(batch_id))
        .withColumn("created_ts", F.current_timestamp())
        .select(
            "instrument",
            "is_st",
            "is_suspended",
            "is_long_suspended",
            "listing_date",
            "listing_age_trading_days",
            "is_new_listing",
            "is_trade_eligible",
            "source_system",
            "created_batch_id",
            "created_ts",
            "trade_date",
        )
    )


def build_fundamental_pit(spark, hdfs_root: str, calendar, end_date: str, batch_id: str):
    financials = latest_by(
        read_optional_parquet(spark, path(hdfs_root, "ods", "financials"), ODS_FINANCIALS_SCHEMA),
        ["instrument", "report_period", "statement_type", "announcement_date", "metric_name"],
    )
    if financials.limit(1).count() == 0:
        return spark.createDataFrame([], FUNDAMENTAL_PIT_SCHEMA)
    cal_idx = calendar_with_index(calendar)
    trade_dates = cal_idx.select(F.col("calendar_date").alias("trade_date")).where(F.col("trade_date") <= F.to_date(F.lit(end_date)))

    events = financials.select(
        "instrument",
        F.to_date("report_period").alias("report_period"),
        F.to_date("announcement_date").alias("announcement_date"),
        "metric_name",
        F.col("metric_value").cast("double").alias("metric_value"),
        "source_system",
    ).where(F.col("announcement_date").isNotNull())
    events = next_trading_day(events, cal_idx, "announcement_date")

    joined = trade_dates.join(events, events.availability_date <= trade_dates.trade_date, "inner")
    w = Window.partitionBy("trade_date", "instrument", "metric_name").orderBy(F.col("availability_date").desc(), F.col("report_period").desc())
    latest = joined.withColumn("_rn", F.row_number().over(w)).where(F.col("_rn") == 1).drop("_rn")
    return (
        latest.groupBy("trade_date", "instrument")
        .agg(
            F.max(F.when(F.col("metric_name") == "roe", F.col("metric_value"))).cast("decimal(28,8)").alias("roe"),
            F.max(F.when(F.col("metric_name") == "netprofit_yoy", F.col("metric_value"))).cast("decimal(28,8)").alias("net_profit_yoy"),
            F.max(F.when(F.col("metric_name") == "pe_ttm", F.col("metric_value"))).cast("decimal(28,8)").alias("pe_ttm"),
            F.max(F.when(F.col("metric_name") == "pb", F.col("metric_value"))).cast("decimal(28,8)").alias("pb"),
            F.max(F.when(F.col("metric_name") == "turnover_rate", F.col("metric_value"))).cast("decimal(28,8)").alias("turnover_rate"),
            F.max("report_period").alias("report_period"),
            F.max("announcement_date").alias("announcement_date"),
            F.max("availability_date").alias("availability_date"),
            F.max("source_system").alias("source_system"),
        )
        .withColumn("created_batch_id", F.lit(batch_id))
        .withColumn("created_ts", F.current_timestamp())
    )


def build_dividend_pit(spark, hdfs_root: str, calendar, end_date: str, batch_id: str):
    dividend = latest_by(
        read_optional_parquet(spark, path(hdfs_root, "ods", "dividend"), ODS_DIVIDEND_SCHEMA),
        ["instrument", "announcement_date", "plan_id"],
    )
    if dividend.limit(1).count() == 0:
        return spark.createDataFrame([], DIVIDEND_PIT_SCHEMA)
    cal_idx = calendar_with_index(calendar)
    trade_dates = cal_idx.select(F.col("calendar_date").alias("trade_date")).where(F.col("trade_date") <= F.to_date(F.lit(end_date)))
    events = dividend.select(
        "instrument",
        F.to_date("announcement_date").alias("announcement_date"),
        F.to_date("record_date").alias("record_date"),
        F.to_date("ex_dividend_date").alias("ex_dividend_date"),
        F.to_date("payment_date").alias("payment_date"),
        F.col("dividend_cash").cast("decimal(28,8)").alias("dividend_cash"),
        F.col("bonus_share_ratio").cast("decimal(28,8)").alias("bonus_share_ratio"),
        F.col("transfer_share_ratio").cast("decimal(28,8)").alias("transfer_share_ratio"),
        "source_system",
    ).where(F.col("announcement_date").isNotNull())
    events = next_trading_day(events, cal_idx, "announcement_date")
    joined = trade_dates.join(events, events.availability_date <= trade_dates.trade_date, "inner")
    w = Window.partitionBy("trade_date", "instrument").orderBy(F.col("availability_date").desc(), F.col("announcement_date").desc())
    return (
        joined.withColumn("_rn", F.row_number().over(w))
        .where(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("created_batch_id", F.lit(batch_id))
        .withColumn("created_ts", F.current_timestamp())
        .select(
            "instrument",
            "announcement_date",
            "availability_date",
            "record_date",
            "ex_dividend_date",
            "payment_date",
            "dividend_cash",
            "bonus_share_ratio",
            "transfer_share_ratio",
            "source_system",
            "created_batch_id",
            "created_ts",
            "trade_date",
        )
    )


def build_industry_pit(spark, hdfs_root: str, calendar, end_date: str, batch_id: str):
    industry = latest_by(
        read_optional_parquet(spark, path(hdfs_root, "ods", "industry"), ODS_INDUSTRY_SCHEMA),
        ["instrument", "industry_standard", "industry_level", "effective_date"],
    )
    if industry.limit(1).count() == 0:
        return spark.createDataFrame([], INDUSTRY_PIT_SCHEMA)
    cal_idx = calendar_with_index(calendar)
    trade_dates = cal_idx.select(F.col("calendar_date").alias("trade_date")).where(F.col("trade_date") <= F.to_date(F.lit(end_date)))
    events = industry.select(
        "instrument",
        "industry_standard",
        "industry_level",
        "industry_code",
        "industry_name",
        F.to_date("effective_date").alias("effective_date"),
        F.to_date("announcement_date").alias("announcement_date"),
        "source_system",
    ).where(F.col("industry_standard").isin("Shenwan_Level_1", "TuShare_stock_basic")).withColumn("visibility_date", F.coalesce(F.col("announcement_date"), F.col("effective_date"))).where(F.col("visibility_date").isNotNull())
    events = next_trading_day(events, cal_idx, "visibility_date")
    joined = trade_dates.join(events, events.availability_date <= trade_dates.trade_date, "inner")
    w = Window.partitionBy("trade_date", "instrument", "industry_standard", "industry_level").orderBy(F.col("effective_date").desc_nulls_last())
    return (
        joined.withColumn("_rn", F.row_number().over(w))
        .where(F.col("_rn") == 1)
        .drop("_rn", "visibility_date")
        .withColumn("created_batch_id", F.lit(batch_id))
        .withColumn("created_ts", F.current_timestamp())
        .select(
            "instrument",
            "industry_standard",
            "industry_level",
            "industry_code",
            "industry_name",
            "effective_date",
            "announcement_date",
            "availability_date",
            "source_system",
            "created_batch_id",
            "created_ts",
            "trade_date",
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Task C: build DWD clean/PIT tables with Spark")
    parser.add_argument("--hdfs-root", default="/quant/v1")
    parser.add_argument("--end-date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--batch-id", default=None)
    args = parser.parse_args()

    batch_id = args.batch_id or new_batch_id("task_c_build_dwd")
    spark = get_spark("v1_task_c_build_dwd")
    try:
        trade_calendar = build_trade_calendar(spark, args.hdfs_root, batch_id)
        require_valid_keys(trade_calendar, ["calendar_date", "exchange"], "dwd.trade_calendar")
        trade_calendar.write.mode("overwrite").format("parquet").save(path(args.hdfs_root, "dwd", "trade_calendar"))

        stock_daily_clean = build_stock_daily_clean(spark, args.hdfs_root, batch_id)
        require_valid_keys(stock_daily_clean, ["trade_date", "instrument"], "dwd.stock_daily_clean")
        write_partitioned(stock_daily_clean, path(args.hdfs_root, "dwd", "stock_daily_clean"))

        index_daily_clean = build_index_daily_clean(spark, args.hdfs_root, batch_id)
        require_valid_keys(index_daily_clean, ["trade_date", "index_code"], "dwd.index_daily_clean")
        write_partitioned(index_daily_clean, path(args.hdfs_root, "dwd", "index_daily_clean"))

        instrument_status_daily = build_instrument_status_daily(spark, args.hdfs_root, trade_calendar, batch_id)
        require_valid_keys(instrument_status_daily, ["trade_date", "instrument"], "dwd.instrument_status_daily")
        write_partitioned(instrument_status_daily, path(args.hdfs_root, "dwd", "instrument_status_daily"))

        fundamental_pit = build_fundamental_pit(spark, args.hdfs_root, trade_calendar, args.end_date, batch_id)
        require_valid_keys(fundamental_pit, ["trade_date", "instrument"], "dwd.fundamental_pit")
        write_partitioned(fundamental_pit, path(args.hdfs_root, "dwd", "fundamental_pit"))

        dividend_pit = build_dividend_pit(spark, args.hdfs_root, trade_calendar, args.end_date, batch_id)
        require_valid_keys(dividend_pit, ["trade_date", "instrument"], "dwd.dividend_pit")
        write_partitioned(dividend_pit, path(args.hdfs_root, "dwd", "dividend_pit"))

        industry_pit = build_industry_pit(spark, args.hdfs_root, trade_calendar, args.end_date, batch_id)
        require_valid_keys(industry_pit, ["trade_date", "instrument", "industry_standard", "industry_level"], "dwd.industry_pit")
        write_partitioned(industry_pit, path(args.hdfs_root, "dwd", "industry_pit"))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
