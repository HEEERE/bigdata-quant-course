from __future__ import annotations

import argparse

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DateType, DecimalType, StringType, StructField, StructType

from quant_pipeline.common.spark import get_spark, path


FUNDAMENTAL_PIT_SCHEMA = StructType(
    [
        StructField("trade_date", DateType(), True),
        StructField("instrument", StringType(), True),
        StructField("roe", DecimalType(28, 8), True),
        StructField("net_profit_yoy", DecimalType(28, 8), True),
        StructField("turnover_rate", DecimalType(28, 8), True),
        StructField("pe_ttm", DecimalType(28, 8), True),
        StructField("pb", DecimalType(28, 8), True),
    ]
)

INDUSTRY_PIT_SCHEMA = StructType(
    [
        StructField("trade_date", DateType(), True),
        StructField("instrument", StringType(), True),
        StructField("industry_standard", StringType(), True),
        StructField("industry_name", StringType(), True),
    ]
)

STATUS_SCHEMA = StructType(
    [
        StructField("trade_date", DateType(), True),
        StructField("instrument", StringType(), True),
        StructField("is_st", BooleanType(), True),
        StructField("is_suspended", BooleanType(), True),
        StructField("is_long_suspended", BooleanType(), True),
        StructField("is_new_listing", BooleanType(), True),
        StructField("is_trade_eligible", BooleanType(), True),
    ]
)


def write_partitioned(df, target_path: str, partition_col: str = "trade_date") -> None:
    df.write.mode("overwrite").format("parquet").partitionBy(partition_col).save(target_path)


def require_valid_keys(df, keys: list[str], table_name: str) -> None:
    null_count = df.where(" OR ".join([f"{key} IS NULL" for key in keys])).limit(1).count()
    if null_count:
        raise ValueError(f"{table_name} has null required keys: {keys}")
    duplicate_count = df.groupBy(*keys).count().where(F.col("count") > 1).limit(1).count()
    if duplicate_count:
        raise ValueError(f"{table_name} has duplicate keys: {keys}")


def path_exists(spark, table_path: str) -> bool:
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    fs = spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)
    return fs.exists(spark.sparkContext._jvm.org.apache.hadoop.fs.Path(table_path))


def read_optional_parquet(spark, table_path: str, schema: StructType):
    if not path_exists(spark, table_path):
        return spark.createDataFrame([], schema)
    return spark.read.schema(schema).parquet(table_path)


def build_factor_panel(spark, hdfs_root: str, start_date: str | None, end_date: str | None):
    stock = spark.read.parquet(path(hdfs_root, "dwd", "stock_daily_clean")).select(
        "trade_date",
        "instrument",
        F.col("close_fwd_adj").cast("double").alias("close_fwd_adj"),
        F.col("amount").cast("double").alias("amount"),
    )

    w = Window.partitionBy("instrument").orderBy("trade_date")
    w20 = w.rowsBetween(-19, 0)
    w60 = w.rowsBetween(-59, 0)
    daily_ret = F.col("close_fwd_adj") / F.lag("close_fwd_adj", 1).over(w) - F.lit(1.0)

    market_features = (
        stock.withColumn("daily_ret", daily_ret)
        .withColumn("ret_20d", F.col("close_fwd_adj") / F.lag("close_fwd_adj", 20).over(w) - F.lit(1.0))
        .withColumn("ret_60d", F.col("close_fwd_adj") / F.lag("close_fwd_adj", 60).over(w) - F.lit(1.0))
        .withColumn("ma_20d", F.avg("close_fwd_adj").over(w20))
        .withColumn("ma_60d", F.avg("close_fwd_adj").over(w60))
        .withColumn("ma_slope_20d", F.col("ma_20d") / F.lag("ma_20d", 20).over(w) - F.lit(1.0))
        .withColumn("volatility_20d", F.stddev_samp("daily_ret").over(w20))
        .withColumn("rolling_max_20d", F.max("close_fwd_adj").over(w20))
        .withColumn("drawdown_20d", F.col("close_fwd_adj") / F.col("rolling_max_20d") - F.lit(1.0))
        .withColumn("max_drawdown_20d", F.min("drawdown_20d").over(w20))
        .withColumn("avg_amount_20d", F.avg("amount").over(w20))
    )
    if start_date:
        market_features = market_features.where(F.col("trade_date") >= F.to_date(F.lit(start_date)))
    if end_date:
        market_features = market_features.where(F.col("trade_date") <= F.to_date(F.lit(end_date)))

    fundamentals = read_optional_parquet(spark, path(hdfs_root, "dwd", "fundamental_pit"), FUNDAMENTAL_PIT_SCHEMA).select(
        "trade_date",
        "instrument",
        F.col("roe").cast("double").alias("roe"),
        F.col("net_profit_yoy").cast("double").alias("net_profit_yoy"),
        F.col("turnover_rate").cast("double").alias("turnover_rate"),
        F.col("pe_ttm").cast("double").alias("pe_ttm"),
        F.col("pb").cast("double").alias("pb"),
    )
    industry = read_optional_parquet(spark, path(hdfs_root, "dwd", "industry_pit"), INDUSTRY_PIT_SCHEMA).select(
        "trade_date",
        "instrument",
        "industry_standard",
        F.col("industry_name").alias("industry_level1"),
    )
    status = read_optional_parquet(spark, path(hdfs_root, "dwd", "instrument_status_daily"), STATUS_SCHEMA).select(
        "trade_date",
        "instrument",
        "is_st",
        "is_suspended",
        "is_long_suspended",
        "is_new_listing",
        "is_trade_eligible",
    )

    panel = (
        market_features.join(fundamentals, ["trade_date", "instrument"], "left")
        .join(industry, ["trade_date", "instrument"], "left")
        .join(status, ["trade_date", "instrument"], "left")
        .select(
            "instrument",
            F.col("ret_20d").cast("decimal(28,8)").alias("ret_20d"),
            F.col("ret_60d").cast("decimal(28,8)").alias("ret_60d"),
            F.col("ma_20d").cast("decimal(28,8)").alias("ma_20d"),
            F.col("ma_60d").cast("decimal(28,8)").alias("ma_60d"),
            F.col("ma_slope_20d").cast("decimal(28,8)").alias("ma_slope_20d"),
            F.col("volatility_20d").cast("decimal(28,8)").alias("volatility_20d"),
            F.col("max_drawdown_20d").cast("decimal(28,8)").alias("max_drawdown_20d"),
            F.col("roe").cast("decimal(28,8)").alias("roe"),
            F.col("net_profit_yoy").cast("decimal(28,8)").alias("net_profit_yoy"),
            F.col("avg_amount_20d").cast("decimal(28,8)").alias("avg_amount_20d"),
            F.col("turnover_rate").cast("decimal(28,8)").alias("turnover_20d"),
            F.col("pe_ttm").cast("decimal(28,8)").alias("pe_ttm"),
            F.col("pb").cast("decimal(28,8)").alias("pb"),
            "industry_standard",
            "industry_level1",
            "is_st",
            "is_suspended",
            "is_long_suspended",
            "is_new_listing",
            "is_trade_eligible",
            F.lit(None).cast("string").alias("created_batch_id"),
            F.current_timestamp().alias("created_ts"),
            "trade_date",
        )
    )
    return panel


def main() -> None:
    parser = argparse.ArgumentParser(description="Task D: build dws.factor_panel with Spark")
    parser.add_argument("--hdfs-root", default="/quant/v1")
    parser.add_argument("--start-date", default=None, help="YYYY-MM-DD")
    parser.add_argument("--end-date", default=None, help="YYYY-MM-DD")
    args = parser.parse_args()

    spark = get_spark("v1_task_d_build_factor_panel")
    try:
        panel = build_factor_panel(spark, args.hdfs_root, args.start_date, args.end_date)
        require_valid_keys(panel, ["trade_date", "instrument"], "dws.factor_panel")
        write_partitioned(panel, path(args.hdfs_root, "dws", "factor_panel"))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
