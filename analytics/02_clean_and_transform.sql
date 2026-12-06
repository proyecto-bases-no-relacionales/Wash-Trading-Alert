USE binance_analytics;

-- ==============================================================================
-- 1. Limpieza y tipado de trades (deduplicando por símbolo y aggregate trade id 'a')
-- ==============================================================================
DROP TABLE IF EXISTS clean_trades;

CREATE TABLE clean_trades AS
WITH parsed AS (
  SELECT
    get_json_object(raw_json, '$.s') AS symbol,
    CAST(get_json_object(raw_json, '$.a') AS BIGINT) AS agg_trade_id,
    CAST(get_json_object(raw_json, '$.p') AS DECIMAL(38, 18)) AS price,
    CAST(get_json_object(raw_json, '$.q') AS DECIMAL(38, 18)) AS qty,
    CAST(get_json_object(raw_json, '$.T') AS BIGINT) AS trade_time_ms,
    CAST(get_json_object(raw_json, '$.E') AS BIGINT) AS event_time_ms,
    CASE
      WHEN LOWER(get_json_object(raw_json, '$.m')) = 'true' THEN TRUE
      WHEN LOWER(get_json_object(raw_json, '$.m')) = 'false' THEN FALSE
      ELSE NULL
    END AS is_buyer_maker
  FROM raw_trades
  WHERE raw_json IS NOT NULL
),
filtered AS (
  SELECT *
  FROM parsed
  WHERE symbol IS NOT NULL
    AND agg_trade_id IS NOT NULL
    AND price > 0
    AND qty > 0
    AND trade_time_ms IS NOT NULL
    AND is_buyer_maker IS NOT NULL
),
dedup AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY symbol, agg_trade_id
      ORDER BY COALESCE(event_time_ms, trade_time_ms) ASC
    ) AS rn
  FROM filtered
)
SELECT
  symbol,
  agg_trade_id,
  price,
  qty,
  trade_time_ms,
  FROM_UNIXTIME(CAST(trade_time_ms / 1000 AS BIGINT)) AS trade_ts,
  is_buyer_maker
FROM dedup
WHERE rn = 1;

-- ==============================================================================
-- 2. Limpieza de book y cálculo de spread (ask - bid)
-- ==============================================================================
DROP TABLE IF EXISTS clean_book;

CREATE TABLE clean_book AS
SELECT
  get_json_object(raw_json, '$.s') AS symbol,
  CAST(get_json_object(raw_json, '$.u') AS BIGINT) AS update_id,
  CAST(get_json_object(raw_json, '$.b') AS DECIMAL(38, 18)) AS best_bid,
  CAST(get_json_object(raw_json, '$.B') AS DECIMAL(38, 18)) AS best_bid_qty,
  CAST(get_json_object(raw_json, '$.a') AS DECIMAL(38, 18)) AS best_ask,
  CAST(get_json_object(raw_json, '$.A') AS DECIMAL(38, 18)) AS best_ask_qty,
  CAST(get_json_object(raw_json, '$.a') AS DECIMAL(38, 18))
    - CAST(get_json_object(raw_json, '$.b') AS DECIMAL(38, 18)) AS spread
FROM raw_book
WHERE raw_json IS NOT NULL
  AND get_json_object(raw_json, '$.s') IS NOT NULL
  AND CAST(get_json_object(raw_json, '$.u') AS BIGINT) IS NOT NULL
  AND CAST(get_json_object(raw_json, '$.b') AS DECIMAL(38, 18)) > 0
  AND CAST(get_json_object(raw_json, '$.B') AS DECIMAL(38, 18)) >= 0
  AND CAST(get_json_object(raw_json, '$.A') AS DECIMAL(38, 18)) >= 0
  AND CAST(get_json_object(raw_json, '$.a') AS DECIMAL(38, 18))
      >= CAST(get_json_object(raw_json, '$.b') AS DECIMAL(38, 18));

-- ==============================================================================
-- 3. Agregación por minuto y par para detección de anomalías / calidad de volumen
-- ==============================================================================
DROP TABLE IF EXISTS features_1min;

CREATE TABLE features_1min AS
WITH minute_trades AS (
  SELECT
    symbol,
    FROM_UNIXTIME(CAST(FLOOR(trade_time_ms / 60000) * 60 AS BIGINT)) AS window_start,
    price,
    qty,
    is_buyer_maker,
    COUNT(*) OVER (PARTITION BY symbol, FLOOR(trade_time_ms / 60000), qty) AS qty_repeat_cnt,
    COUNT(*) OVER (PARTITION BY symbol, FLOOR(trade_time_ms / 60000)) AS total_trades_in_min
  FROM clean_trades
)
SELECT
  symbol,
  window_start,
  MAX(total_trades_in_min) AS trade_count,
  AVG(price) AS avg_price,
  SUM(qty) AS volume_qty,
  AVG(CASE WHEN is_buyer_maker = FALSE THEN 1.0 ELSE 0.0 END) AS pct_aggressive_buyers,
  AVG(CASE WHEN qty_repeat_cnt > 1 THEN 1.0 ELSE 0.0 END) AS pct_repeated_size,
  (
    CASE WHEN MAX(total_trades_in_min) >= 20 THEN 1 ELSE 0 END
    + CASE WHEN AVG(CASE WHEN qty_repeat_cnt > 1 THEN 1.0 ELSE 0.0 END) >= 0.30 THEN 1 ELSE 0 END
    + CASE WHEN ABS(AVG(CASE WHEN is_buyer_maker = FALSE THEN 1.0 ELSE 0.0 END) - 0.5) <= 0.05 THEN 1 ELSE 0 END
  ) AS anomaly_score
FROM minute_trades
GROUP BY symbol, window_start;
