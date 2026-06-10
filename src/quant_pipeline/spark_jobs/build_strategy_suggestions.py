from __future__ import annotations

import argparse
from pathlib import Path

import yaml
from pyspark.sql import Window
from pyspark.sql import functions as F

from quant_pipeline.common.ids import new_batch_id
from quant_pipeline.common.spark import get_spark, path


def load_config(config_path: str) -> dict:
    with Path(config_path).open("r", encoding="utf-8") as file:
        config = yaml.safe_load(file)
    if config.get("version") != "v1":
        raise ValueError(f"unsupported strategy config version: {config.get('version')}")
    if config.get("research_only") is not True:
        raise ValueError("strategy suggestions must remain research-only in v1")
    for strategy_id, strategy_config in config.get("strategies", {}).items():
        weight_sum = sum(strategy_config.get("weights", {}).values())
        if abs(weight_sum - 1.0) > 1e-9:
            raise ValueError(f"{strategy_id} weights must sum to 1.0, got {weight_sum}")
    return config


def require_valid_keys(df, keys: list[str], table_name: str) -> None:
    null_count = df.where(" OR ".join([f"{key} IS NULL" for key in keys])).limit(1).count()
    if null_count:
        raise ValueError(f"{table_name} has null required keys: {keys}")
    duplicate_count = df.groupBy(*keys).count().where(F.col("count") > 1).limit(1).count()
    if duplicate_count:
        raise ValueError(f"{table_name} has duplicate keys: {keys}")


def write_partitioned(df, target_path: str) -> None:
    df.write.mode("overwrite").format("parquet").partitionBy("trade_date").save(target_path)


def high_is_good(column: str, rank_group: str):
    window = Window.partitionBy("trade_date", rank_group).orderBy(F.col(column).asc_nulls_first())
    return F.cume_dist().over(window)


def low_is_good(column: str, rank_group: str):
    window = Window.partitionBy("trade_date", rank_group).orderBy(F.col(column).desc_nulls_first())
    return F.cume_dist().over(window)


def load_feature_base(spark, hdfs_root: str, start_date: str | None, end_date: str | None):
    stock = spark.read.parquet(path(hdfs_root, "dwd", "stock_daily_clean")).select(
        "trade_date",
        "instrument",
        F.col("close_fwd_adj").cast("double").alias("close_fwd_adj"),
        F.col("amount").cast("double").alias("amount"),
    )
    window = Window.partitionBy("instrument").orderBy("trade_date")
    window_5d = window.rowsBetween(-4, 0)
    short_features = (
        stock.withColumn("daily_ret", F.col("close_fwd_adj") / F.lag("close_fwd_adj", 1).over(window) - F.lit(1.0))
        .withColumn("ret_3d", F.col("close_fwd_adj") / F.lag("close_fwd_adj", 3).over(window) - F.lit(1.0))
        .withColumn("ret_5d", F.col("close_fwd_adj") / F.lag("close_fwd_adj", 5).over(window) - F.lit(1.0))
        .withColumn("volatility_5d", F.stddev_samp("daily_ret").over(window_5d))
        .withColumn("avg_amount_5d", F.avg("amount").over(window_5d))
        .select("trade_date", "instrument", "ret_3d", "ret_5d", "volatility_5d", "avg_amount_5d")
    )

    panel = spark.read.parquet(path(hdfs_root, "dws", "factor_panel")).select(
        "trade_date",
        "instrument",
        F.col("ret_20d").cast("double").alias("ret_20d"),
        F.col("ret_60d").cast("double").alias("ret_60d"),
        F.col("ma_slope_20d").cast("double").alias("ma_slope_20d"),
        F.col("volatility_20d").cast("double").alias("volatility_20d"),
        F.col("max_drawdown_20d").cast("double").alias("max_drawdown_20d"),
        F.col("avg_amount_20d").cast("double").alias("avg_amount_20d"),
        F.col("roe").cast("double").alias("roe"),
        F.col("net_profit_yoy").cast("double").alias("net_profit_yoy"),
        "is_trade_eligible",
    )
    base = panel.join(short_features, ["trade_date", "instrument"], "left")
    if start_date:
        base = base.where(F.col("trade_date") >= F.to_date(F.lit(start_date)))
    if end_date:
        base = base.where(F.col("trade_date") <= F.to_date(F.lit(end_date)))
    return base


def common_output(
    scored,
    *,
    strategy_id: str,
    strategy_config: dict,
    batch_id: str,
    valid_data,
    risk_condition,
    risk_reason: str,
    reason,
    confidence,
):
    thresholds = strategy_config["thresholds"]
    eligible = F.coalesce(F.col("is_trade_eligible"), F.lit(False))
    action = (
        F.when(~eligible, F.lit("EXCLUDE"))
        .when(~valid_data, F.lit("INSUFFICIENT_DATA"))
        .when(risk_condition, F.lit("WATCH_RISK"))
        .when(F.col("signal_score") >= F.lit(thresholds["research_candidate"]), F.lit("RESEARCH_CANDIDATE"))
        .when(F.col("signal_score") >= F.lit(thresholds["watch"]), F.lit("WATCH"))
        .otherwise(F.lit("AVOID"))
    )
    output_reason = (
        F.when(~eligible, F.lit("Excluded by ST, suspension, long-suspension, or new-listing rules."))
        .when(~valid_data, F.lit("Insufficient lookback history for this strategy horizon."))
        .when(risk_condition, F.lit(risk_reason))
        .otherwise(reason)
    )
    rank_window = Window.partitionBy("trade_date", "_rank_eligible").orderBy(
        F.col("signal_score").desc_nulls_last(), F.col("instrument")
    )
    return (
        scored.withColumn("_rank_eligible", valid_data & eligible)
        .withColumn("strategy_rank_raw", F.row_number().over(rank_window))
        .select(
            "instrument",
            F.lit(strategy_id).alias("strategy_id"),
            F.lit(strategy_config["horizon_label"]).alias("horizon_label"),
            F.lit(strategy_config["review_frequency"]).alias("review_frequency"),
            action.alias("suggestion_action"),
            F.col("signal_score").cast("decimal(18,8)").alias("signal_score"),
            F.when(valid_data & eligible, F.col("strategy_rank_raw")).cast("int").alias("strategy_rank"),
            confidence.alias("confidence"),
            output_reason.alias("reason"),
            F.lit(strategy_config["risk_note"]).alias("risk_note"),
            F.lit(strategy_config["holding_days"]["min"]).cast("int").alias("suggested_holding_days_min"),
            F.lit(strategy_config["holding_days"]["max"]).cast("int").alias("suggested_holding_days_max"),
            F.lit(False).alias("is_validated_strategy"),
            F.lit(True).alias("is_research_only"),
            F.lit(batch_id).alias("created_batch_id"),
            F.current_timestamp().alias("created_ts"),
            "trade_date",
        )
    )


def build_ultra_short(base, strategy_config: dict, batch_id: str):
    weights = strategy_config["weights"]
    thresholds = strategy_config["thresholds"]
    valid_data = (
        F.col("ret_3d").isNotNull()
        & F.col("ret_5d").isNotNull()
        & F.col("volatility_5d").isNotNull()
        & F.col("avg_amount_5d").isNotNull()
    )
    scored = (
        base.withColumn("_ultra_rank_group", valid_data & F.coalesce(F.col("is_trade_eligible"), F.lit(False)))
        .withColumn("_ret_5d_score", high_is_good("ret_5d", "_ultra_rank_group"))
        .withColumn("_ret_3d_score", high_is_good("ret_3d", "_ultra_rank_group"))
        .withColumn("_volatility_5d_score", low_is_good("volatility_5d", "_ultra_rank_group"))
        .withColumn("_avg_amount_5d_score", high_is_good("avg_amount_5d", "_ultra_rank_group"))
        .withColumn(
            "signal_score",
            F.when(
                valid_data,
                F.col("_ret_5d_score") * F.lit(weights["ret_5d"])
                + F.col("_ret_3d_score") * F.lit(weights["ret_3d"])
                + F.col("_volatility_5d_score") * F.lit(weights["low_volatility_5d"])
                + F.col("_avg_amount_5d_score") * F.lit(weights["avg_amount_5d"]),
            ),
        )
    )
    risk_condition = (F.col("ret_5d") > F.lit(thresholds["max_ret_5d"])) | (
        F.col("volatility_5d") > F.lit(thresholds["max_volatility_5d"])
    )
    reason = F.format_string(
        "3d return=%.4f; 5d return=%.4f; 5d volatility=%.4f; 5d average amount=%.0f.",
        F.col("ret_3d"),
        F.col("ret_5d"),
        F.col("volatility_5d"),
        F.col("avg_amount_5d"),
    )
    confidence = F.when(valid_data, F.lit("HIGH")).otherwise(F.lit("LOW"))
    return common_output(
        scored,
        strategy_id="ultra_short",
        strategy_config=strategy_config,
        batch_id=batch_id,
        valid_data=valid_data,
        risk_condition=risk_condition,
        risk_reason="Short-horizon momentum or volatility exceeds the configured risk guardrail.",
        reason=reason,
        confidence=confidence,
    )


def build_medium_short(base, strategy_config: dict, batch_id: str):
    weights = strategy_config["weights"]
    thresholds = strategy_config["thresholds"]
    valid_data = (
        F.col("ret_20d").isNotNull()
        & F.col("ret_60d").isNotNull()
        & F.col("ma_slope_20d").isNotNull()
        & F.col("volatility_20d").isNotNull()
        & F.col("avg_amount_20d").isNotNull()
    )
    scored = (
        base.withColumn("_medium_rank_group", valid_data & F.coalesce(F.col("is_trade_eligible"), F.lit(False)))
        .withColumn("_ret_20d_score", high_is_good("ret_20d", "_medium_rank_group"))
        .withColumn("_ret_60d_score", high_is_good("ret_60d", "_medium_rank_group"))
        .withColumn("_ma_slope_20d_score", high_is_good("ma_slope_20d", "_medium_rank_group"))
        .withColumn("_volatility_20d_score", low_is_good("volatility_20d", "_medium_rank_group"))
        .withColumn("_avg_amount_20d_score", high_is_good("avg_amount_20d", "_medium_rank_group"))
        .withColumn("_roe_score", high_is_good("_roe_neutral", "_medium_rank_group"))
        .withColumn("_net_profit_yoy_score", high_is_good("_net_profit_yoy_neutral", "_medium_rank_group"))
        .withColumn(
            "signal_score",
            F.when(
                valid_data,
                F.col("_ret_20d_score") * F.lit(weights["ret_20d"])
                + F.col("_ret_60d_score") * F.lit(weights["ret_60d"])
                + F.col("_ma_slope_20d_score") * F.lit(weights["ma_slope_20d"])
                + F.col("_volatility_20d_score") * F.lit(weights["low_volatility_20d"])
                + F.col("_avg_amount_20d_score") * F.lit(weights["avg_amount_20d"])
                + F.col("_roe_score") * F.lit(weights["roe"])
                + F.col("_net_profit_yoy_score") * F.lit(weights["net_profit_yoy"]),
            ),
        )
    )
    risk_condition = (F.col("volatility_20d") > F.lit(thresholds["max_volatility_20d"])) | (
        F.col("max_drawdown_20d") < F.lit(thresholds["min_max_drawdown_20d"])
    )
    reason = F.format_string(
        "20d return=%.4f; 60d return=%.4f; 20d MA slope=%.4f; 20d volatility=%.4f; max drawdown=%.4f.",
        F.col("ret_20d"),
        F.col("ret_60d"),
        F.col("ma_slope_20d"),
        F.col("volatility_20d"),
        F.col("max_drawdown_20d"),
    )
    quality_count = F.col("roe").isNotNull().cast("int") + F.col("net_profit_yoy").isNotNull().cast("int")
    confidence = (
        F.when(valid_data & (quality_count == F.lit(2)), F.lit("HIGH"))
        .when(valid_data, F.lit("MEDIUM"))
        .otherwise(F.lit("LOW"))
    )
    return common_output(
        scored,
        strategy_id="medium_short",
        strategy_config=strategy_config,
        batch_id=batch_id,
        valid_data=valid_data,
        risk_condition=risk_condition,
        risk_reason="Medium-short volatility or drawdown exceeds the configured risk guardrail.",
        reason=reason,
        confidence=confidence,
    )


def build_suggestions(spark, hdfs_root: str, config: dict, start_date: str | None, end_date: str | None, batch_id: str):
    base = (
        load_feature_base(spark, hdfs_root, start_date, end_date)
        .withColumn("_roe_neutral", F.coalesce(F.col("roe"), F.lit(0.0)))
        .withColumn("_net_profit_yoy_neutral", F.coalesce(F.col("net_profit_yoy"), F.lit(0.0)))
    )
    ultra_short = build_ultra_short(base, config["strategies"]["ultra_short"], batch_id)
    medium_short = build_medium_short(base, config["strategies"]["medium_short"], batch_id)
    return ultra_short.unionByName(medium_short)


def main() -> None:
    project_root = Path(__file__).resolve().parents[3]
    parser = argparse.ArgumentParser(description="Task E: build research-only ultra-short and medium-short suggestions")
    parser.add_argument("--hdfs-root", default="/quant/v1")
    parser.add_argument("--start-date", default=None, help="YYYY-MM-DD")
    parser.add_argument("--end-date", default=None, help="YYYY-MM-DD")
    parser.add_argument("--strategy-config", default=str(project_root / "config" / "strategy_suggestions.v1.yaml"))
    parser.add_argument("--batch-id", default=None)
    args = parser.parse_args()

    config = load_config(args.strategy_config)
    batch_id = args.batch_id or new_batch_id("task_e_strategy_suggestions")
    spark = get_spark("v1_task_e_strategy_suggestions")
    try:
        suggestions = build_suggestions(spark, args.hdfs_root, config, args.start_date, args.end_date, batch_id)
        require_valid_keys(suggestions, ["trade_date", "instrument", "strategy_id"], "ads.strategy_suggestion")
        write_partitioned(suggestions, path(args.hdfs_root, "ads", "strategy_suggestion"))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
