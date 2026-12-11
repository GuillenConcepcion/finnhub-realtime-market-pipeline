-- ==============================================================================
-- Apache Cassandra Time-Series Schema for Real-Time Market Pipeline
-- Optimized with date-bucketed partition keys ((symbol, trade_date)) and
-- TimeWindowCompactionStrategy (TWCS) to prevent unbounded partition growth.
-- ==============================================================================

-- For multi-AZ production clusters, use NetworkTopologyStrategy with RF >= 3.
CREATE KEYSPACE IF NOT EXISTS market_data
WITH replication = {
    'class': 'SimpleStrategy',
    'replication_factor': 1
};

USE market_data;

-- 1. Raw normalized market trade ticks
CREATE TABLE IF NOT EXISTS trades_by_symbol (
    symbol text,
    trade_date text,
    event_time timestamp,
    trade_id text,
    price double,
    volume double,
    conditions list<text>,
    source text,
    ingested_at timestamp,
    PRIMARY KEY ((symbol, trade_date), event_time, trade_id)
) WITH CLUSTERING ORDER BY (event_time DESC, trade_id ASC)
  AND compaction = {
      'class': 'TimeWindowCompactionStrategy',
      'compaction_window_unit': 'DAYS',
      'compaction_window_size': 1
  }
  AND default_time_to_live = 2592000;

-- 2. 1-minute tumbling OHLCV + VWAP aggregations from Spark Structured Streaming
CREATE TABLE IF NOT EXISTS ohlcv_1m_by_symbol (
    symbol text,
    trade_date text,
    window_start timestamp,
    window_end timestamp,
    open_price double,
    high_price double,
    low_price double,
    close_price double,
    total_volume double,
    vwap double,
    trade_count bigint,
    price_stddev double,
    PRIMARY KEY ((symbol, trade_date), window_start)
) WITH CLUSTERING ORDER BY (window_start DESC)
  AND compaction = {
      'class': 'TimeWindowCompactionStrategy',
      'compaction_window_unit': 'DAYS',
      'compaction_window_size': 1
  }
  AND default_time_to_live = 7776000;

-- 3. Real-time statistical price anomaly events (Z-Score)
CREATE TABLE IF NOT EXISTS market_anomalies (
    symbol text,
    trade_date text,
    detected_at timestamp,
    trade_id text,
    price double,
    baseline_vwap double,
    price_stddev double,
    z_score double,
    severity text,
    PRIMARY KEY ((symbol, trade_date), detected_at, trade_id)
) WITH CLUSTERING ORDER BY (detected_at DESC, trade_id ASC)
  AND compaction = {
      'class': 'TimeWindowCompactionStrategy',
      'compaction_window_unit': 'DAYS',
      'compaction_window_size': 1
  }
  AND default_time_to_live = 7776000;
