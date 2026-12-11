"""Pure PySpark Structured Streaming transformations for financial market ticks."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DoubleType, LongType, StringType, StructField, StructType

TRADE_EVENT_SCHEMA = StructType(
    [
        StructField("trade_id", StringType(), nullable=False),
        StructField("symbol", StringType(), nullable=False),
        StructField("price", DoubleType(), nullable=False),
        StructField("volume", DoubleType(), nullable=False),
        StructField("event_timestamp_ms", LongType(), nullable=False),
        StructField("event_time_iso", StringType(), nullable=False),
        StructField("trade_date", StringType(), nullable=False),
        StructField("conditions", ArrayType(StringType()), nullable=True),
        StructField("source", StringType(), nullable=False),
        StructField("ingested_at_iso", StringType(), nullable=False),
    ]
)


def parse_kafka_trade_stream(kafka_df: DataFrame) -> DataFrame:
    """Deserialize Kafka JSON payloads into a strongly typed trade DataFrame."""
    parsed = (
        kafka_df.select(F.col("value").cast("string").alias("json_str"))
        .select(F.from_json(F.col("json_str"), TRADE_EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .filter(
            F.col("trade_id").isNotNull()
            & F.col("symbol").isNotNull()
            & (F.col("price") > 0.0)
            & (F.col("volume") >= 0.0)
        )
        .withColumn("event_time", (F.col("event_timestamp_ms") / F.lit(1000.0)).cast("timestamp"))
        .withColumn("ingested_at", F.to_timestamp(F.col("ingested_at_iso")))
        .withColumn("conditions", F.coalesce(F.col("conditions"), F.array().cast("array<string>")))
    )
    return parsed


def compute_ohlcv_1m(trades_df: DataFrame, watermark_delay: str = "10 seconds") -> DataFrame:
    """Aggregate normalized trades into watermarked 1-minute OHLCV + VWAP bars."""
    watermarked = trades_df.withWatermark("event_time", watermark_delay)

    aggregated = (
        watermarked.groupBy(
            F.window(F.col("event_time"), "1 minute"),
            F.col("symbol"),
            F.col("trade_date"),
        )
        .agg(
            F.min(F.struct(F.col("event_time"), F.col("trade_id"), F.col("price")))
            .getField("price")
            .alias("open_price"),
            F.max(F.col("price")).alias("high_price"),
            F.min(F.col("price")).alias("low_price"),
            F.max(F.struct(F.col("event_time"), F.col("trade_id"), F.col("price")))
            .getField("price")
            .alias("close_price"),
            F.sum(F.col("volume")).alias("total_volume"),
            F.sum(F.col("price") * F.col("volume")).alias("_dollar_volume"),
            F.count(F.lit(1)).alias("trade_count"),
            F.coalesce(F.stddev_pop(F.col("price")), F.lit(0.0)).alias("price_stddev"),
        )
        .withColumn(
            "vwap",
            F.when(
                F.col("total_volume") > 0.0, F.col("_dollar_volume") / F.col("total_volume")
            ).otherwise(F.col("close_price")),
        )
        .select(
            F.col("symbol"),
            F.col("trade_date"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("open_price"),
            F.col("high_price"),
            F.col("low_price"),
            F.col("close_price"),
            F.col("total_volume"),
            F.col("vwap"),
            F.col("trade_count"),
            F.col("price_stddev"),
        )
    )
    return aggregated


def detect_price_anomalies(
    trades_batch_df: DataFrame,
    zscore_threshold: float = 2.5,
) -> DataFrame:
    """Identify intra-batch statistical price anomalies using volume-weighted Z-scores."""
    stats_df = (
        trades_batch_df.groupBy("symbol", "trade_date")
        .agg(
            F.sum(F.col("price") * F.col("volume")).alias("_dv"),
            F.sum(F.col("volume")).alias("_tv"),
            F.avg(F.col("price")).alias("_mean_p"),
            F.stddev_pop(F.col("price")).alias("price_stddev"),
        )
        .withColumn(
            "baseline_vwap",
            F.when(F.col("_tv") > 0.0, F.col("_dv") / F.col("_tv")).otherwise(F.col("_mean_p")),
        )
        .select("symbol", "trade_date", "baseline_vwap", "price_stddev")
    )

    anomalies = (
        trades_batch_df.join(stats_df, on=["symbol", "trade_date"], how="inner")
        .filter(F.col("price_stddev") > F.lit(1e-9))
        .withColumn(
            "z_score",
            F.abs(F.col("price") - F.col("baseline_vwap")) / F.col("price_stddev"),
        )
        .filter(F.col("z_score") >= F.lit(zscore_threshold))
        .withColumn(
            "severity",
            F.when(F.col("z_score") >= F.lit(3.5), F.lit("HIGH")).otherwise(F.lit("MEDIUM")),
        )
        .select(
            F.col("symbol"),
            F.col("trade_date"),
            F.col("event_time").alias("detected_at"),
            F.col("trade_id"),
            F.col("price"),
            F.col("baseline_vwap"),
            F.col("price_stddev"),
            F.col("z_score"),
            F.col("severity"),
        )
    )
    return anomalies
