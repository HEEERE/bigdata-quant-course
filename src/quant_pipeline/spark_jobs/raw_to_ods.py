from __future__ import annotations

import argparse

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from quant_pipeline.common.ids import new_batch_id
from quant_pipeline.common.spark import get_spark, path


AUDIT_FIELDS = [
    StructField("source_system", StringType(), True),
    StructField("source_endpoint", StringType(), True),
    StructField("ingest_date", StringType(), True),
    StructField("ingest_batch_id", StringType(), True),
    StructField("ingest_ts", StringType(), True),
    StructField("raw_payload_hash", StringType(), True),
]

RAW_FINANCIALS_SCHEMA = StructType(
    [
        StructField("instrument", StringType(), True),
        StructField("source_symbol", StringType(), True),
        StructField("report_period", StringType(), True),
        StructField("statement_type", StringType(), True),
        StructField("announcement_date", StringType(), True),
        StructField("fiscal_year", IntegerType(), True),
        StructField("fiscal_quarter", IntegerType(), True),
        StructField("metric_name", StringType(), True),
        StructField("metric_value", DoubleType(), True),
        StructField("currency", StringType(), True),
        *AUDIT_FIELDS,
    ]
)

RAW_DIVIDEND_SCHEMA = StructType(
    [
        StructField("instrument", StringType(), True),
        StructField("source_symbol", StringType(), True),
        StructField("plan_id", StringType(), True),
        StructField("announcement_date", StringType(), True),
        StructField("record_date", StringType(), True),
        StructField("ex_dividend_date", StringType(), True),
        StructField("payment_date", StringType(), True),
        StructField("dividend_cash", DoubleType(), True),
        StructField("bonus_share_ratio", DoubleType(), True),
        StructField("transfer_share_ratio", DoubleType(), True),
        *AUDIT_FIELDS,
    ]
)

RAW_INDUSTRY_SCHEMA = StructType(
    [
        StructField("instrument", StringType(), True),
        StructField("source_symbol", StringType(), True),
        StructField("industry_standard", StringType(), True),
        StructField("industry_level", StringType(), True),
        StructField("industry_code", StringType(), True),
        StructField("industry_name", StringType(), True),
        StructField("effective_date", StringType(), True),
        StructField("announcement_date", StringType(), True),
        *AUDIT_FIELDS,
    ]
)

RAW_ADJUST_FACTOR_SCHEMA = StructType(
    [
        StructField("trade_date", StringType(), True),
        StructField("instrument", StringType(), True),
        StructField("source_symbol", StringType(), True),
        StructField("adj_factor", DoubleType(), True),
        *AUDIT_FIELDS,
    ]
)


def require_valid_keys(df, keys: list[str], table_name: str) -> None:
    null_expr = " OR ".join([f"{key} IS NULL" for key in keys])
    if df.where(null_expr).limit(1).count():
        raise ValueError(f"{table_name} has null required keys: {keys}")


def path_exists(spark, table_path: str) -> bool:
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    fs = spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)
    return fs.exists(spark.sparkContext._jvm.org.apache.hadoop.fs.Path(table_path))


def align_to_schema(df, schema: StructType):
    available_columns = set(df.columns)
    return df.select(
        *[
            (
                F.col(field.name)
                if field.name in available_columns
                else F.lit(None)
            )
            .cast(field.dataType)
            .alias(field.name)
            for field in schema.fields
        ]
    )


def read_optional_parquet(spark, table_path: str, schema: StructType):
    if not path_exists(spark, table_path):
        return spark.createDataFrame([], schema)
    return align_to_schema(spark.read.parquet(table_path), schema)


def write_partitioned(df, target_path: str, partition_col: str) -> None:
    writer = df.write.mode("overwrite").format("parquet")
    if df.limit(1).count() == 0:
        writer.save(target_path)
    else:
        writer.partitionBy(partition_col).save(target_path)


def common_audit(df, batch_id: str):
    return (
        df.withColumn("source_ingest_date", F.to_date("ingest_date"))
        .withColumnRenamed("ingest_batch_id", "source_ingest_batch_id")
        .withColumn("created_batch_id", F.lit(batch_id))
        .withColumn("created_ts", F.current_timestamp())
    )


def normalize_market_daily(spark, hdfs_root: str, batch_id: str) -> None:
    stock = common_audit(spark.read.parquet(path(hdfs_root, "raw", "stock_daily")), batch_id).select(
        "instrument",
        "source_symbol",
        F.col("open").cast("decimal(18,6)").alias("open"),
        F.col("high").cast("decimal(18,6)").alias("high"),
        F.col("low").cast("decimal(18,6)").alias("low"),
        F.col("close").cast("decimal(18,6)").alias("close"),
        F.col("pre_close").cast("decimal(18,6)").alias("pre_close"),
        F.col("volume").cast("decimal(24,6)").alias("volume"),
        F.col("amount").cast("decimal(24,6)").alias("amount"),
        "source_system",
        "source_endpoint",
        "source_ingest_date",
        "source_ingest_batch_id",
        "raw_payload_hash",
        "created_batch_id",
        "created_ts",
        F.to_date("trade_date").alias("trade_date"),
    )
    require_valid_keys(stock, ["trade_date", "instrument"], "ods.stock_daily")
    write_partitioned(stock, path(hdfs_root, "ods", "stock_daily"), "trade_date")

    index = common_audit(spark.read.parquet(path(hdfs_root, "raw", "index_daily")), batch_id).select(
        "index_code",
        "source_symbol",
        F.col("open").cast("decimal(18,6)").alias("open"),
        F.col("high").cast("decimal(18,6)").alias("high"),
        F.col("low").cast("decimal(18,6)").alias("low"),
        F.col("close").cast("decimal(18,6)").alias("close"),
        F.col("pre_close").cast("decimal(18,6)").alias("pre_close"),
        F.col("volume").cast("decimal(24,6)").alias("volume"),
        F.col("amount").cast("decimal(24,6)").alias("amount"),
        "source_system",
        "source_endpoint",
        "source_ingest_date",
        "source_ingest_batch_id",
        "raw_payload_hash",
        "created_batch_id",
        "created_ts",
        F.to_date("trade_date").alias("trade_date"),
    )
    require_valid_keys(index, ["trade_date", "index_code"], "ods.index_daily")
    write_partitioned(index, path(hdfs_root, "ods", "index_daily"), "trade_date")

    factors = common_audit(read_optional_parquet(spark, path(hdfs_root, "raw", "adjust_factor"), RAW_ADJUST_FACTOR_SCHEMA), batch_id).select(
        "instrument",
        "source_symbol",
        F.col("adj_factor").cast("decimal(24,10)").alias("adj_factor"),
        "source_system",
        "source_endpoint",
        "source_ingest_date",
        "source_ingest_batch_id",
        "raw_payload_hash",
        "created_batch_id",
        "created_ts",
        F.to_date("trade_date").alias("trade_date"),
    )
    require_valid_keys(factors, ["trade_date", "instrument"], "ods.adjust_factor")
    write_partitioned(factors, path(hdfs_root, "ods", "adjust_factor"), "trade_date")

    status = common_audit(spark.read.parquet(path(hdfs_root, "raw", "trading_status")), batch_id).select(
        "instrument",
        "source_symbol",
        F.col("is_st").cast("boolean").alias("is_st"),
        F.col("is_suspended").cast("boolean").alias("is_suspended"),
        F.col("suspension_reason").cast("string").alias("suspension_reason"),
        F.to_date("listing_date").alias("listing_date"),
        F.to_date("delisting_date").alias("delisting_date"),
        "source_system",
        "source_endpoint",
        "source_ingest_date",
        "source_ingest_batch_id",
        "raw_payload_hash",
        "created_batch_id",
        "created_ts",
        F.to_date("trade_date").alias("trade_date"),
    )
    require_valid_keys(status, ["trade_date", "instrument"], "ods.trading_status")
    write_partitioned(status, path(hdfs_root, "ods", "trading_status"), "trade_date")

    calendar = common_audit(spark.read.parquet(path(hdfs_root, "raw", "trading_calendar")), batch_id).select(
        F.to_date("calendar_date").alias("calendar_date"),
        "exchange",
        F.col("is_trading_day").cast("boolean").alias("is_trading_day"),
        F.to_date("previous_trade_date").alias("previous_trade_date"),
        F.to_date("next_trade_date").alias("next_trade_date"),
        "source_system",
        "source_endpoint",
        "source_ingest_date",
        "source_ingest_batch_id",
        "raw_payload_hash",
        "created_batch_id",
        "created_ts",
        F.to_date("ingest_date").alias("ingest_date"),
    )
    require_valid_keys(calendar, ["calendar_date", "exchange", "ingest_date"], "ods.trading_calendar")
    write_partitioned(calendar, path(hdfs_root, "ods", "trading_calendar"), "ingest_date")


def normalize_fundamental_events(spark, hdfs_root: str, batch_id: str) -> None:
    financials = common_audit(read_optional_parquet(spark, path(hdfs_root, "raw", "financials"), RAW_FINANCIALS_SCHEMA), batch_id).select(
        "instrument",
        "source_symbol",
        F.to_date("report_period").alias("report_period"),
        "statement_type",
        F.to_date("announcement_date").alias("announcement_date"),
        F.col("fiscal_year").cast("int").alias("fiscal_year"),
        F.col("fiscal_quarter").cast("int").alias("fiscal_quarter"),
        "metric_name",
        F.col("metric_value").cast("decimal(28,8)").alias("metric_value"),
        "currency",
        "source_system",
        "source_endpoint",
        "source_ingest_date",
        "source_ingest_batch_id",
        "raw_payload_hash",
        "created_batch_id",
        "created_ts",
        F.to_date("ingest_date").alias("ingest_date"),
    )
    require_valid_keys(financials, ["instrument", "metric_name", "ingest_date"], "ods.financials")
    write_partitioned(financials, path(hdfs_root, "ods", "financials"), "ingest_date")

    dividend = common_audit(read_optional_parquet(spark, path(hdfs_root, "raw", "dividend"), RAW_DIVIDEND_SCHEMA), batch_id).select(
        "instrument",
        "source_symbol",
        "plan_id",
        F.to_date("announcement_date").alias("announcement_date"),
        F.to_date("record_date").alias("record_date"),
        F.to_date("ex_dividend_date").alias("ex_dividend_date"),
        F.to_date("payment_date").alias("payment_date"),
        F.col("dividend_cash").cast("decimal(28,8)").alias("dividend_cash"),
        F.col("bonus_share_ratio").cast("decimal(28,8)").alias("bonus_share_ratio"),
        F.col("transfer_share_ratio").cast("decimal(28,8)").alias("transfer_share_ratio"),
        "source_system",
        "source_endpoint",
        "source_ingest_date",
        "source_ingest_batch_id",
        "raw_payload_hash",
        "created_batch_id",
        "created_ts",
        F.to_date("ingest_date").alias("ingest_date"),
    )
    require_valid_keys(dividend, ["instrument", "announcement_date", "plan_id", "ingest_date"], "ods.dividend")
    write_partitioned(dividend, path(hdfs_root, "ods", "dividend"), "ingest_date")

    industry = common_audit(read_optional_parquet(spark, path(hdfs_root, "raw", "industry"), RAW_INDUSTRY_SCHEMA), batch_id).select(
        "instrument",
        "source_symbol",
        "industry_standard",
        "industry_level",
        "industry_code",
        "industry_name",
        F.to_date("effective_date").alias("effective_date"),
        F.to_date("announcement_date").alias("announcement_date"),
        "source_system",
        "source_endpoint",
        "source_ingest_date",
        "source_ingest_batch_id",
        "raw_payload_hash",
        "created_batch_id",
        "created_ts",
        F.to_date("ingest_date").alias("ingest_date"),
    )
    require_valid_keys(industry, ["instrument", "industry_standard", "industry_level", "ingest_date"], "ods.industry")
    write_partitioned(industry, path(hdfs_root, "ods", "industry"), "ingest_date")


def main() -> None:
    parser = argparse.ArgumentParser(description="Build ODS standardized tables from raw snapshots")
    parser.add_argument("--hdfs-root", default="/quant/v1")
    parser.add_argument("--job", choices=["market", "fundamental", "all"], default="all")
    parser.add_argument("--batch-id", default=None)
    args = parser.parse_args()

    batch_id = args.batch_id or new_batch_id("raw_to_ods")
    spark = get_spark("v1_raw_to_ods")
    try:
        if args.job in {"market", "all"}:
            normalize_market_daily(spark, args.hdfs_root, batch_id)
        if args.job in {"fundamental", "all"}:
            normalize_fundamental_events(spark, args.hdfs_root, batch_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
