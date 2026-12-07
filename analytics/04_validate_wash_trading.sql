-- ==============================================================================
-- Validación controlada del detector de wash trading (sin alterar datos reales)
-- Compara un minuto sintético con patrón clásico de wash trading (esperado: 4/4)
-- contra un minuto orgánico normal (esperado: 0/4).
-- ==============================================================================
USE binance_analytics;

WITH synthetic_wash AS (
  SELECT
    'WASH_TEST_PAIR' AS scenario,
    'BTCUSDT' AS symbol,
    CAST(1764000000000 AS BIGINT) + pos * 1000 AS trade_time_ms,
    CAST(900000000 + pos AS BIGINT) AS agg_trade_id,
    CAST(65000.00 AS DECIMAL(38, 18)) AS price,
    CAST(0.5000 AS DECIMAL(38, 18)) AS qty,
    (pos % 2 = 0) AS is_buyer_maker
  FROM (SELECT 1 AS dummy) d
  LATERAL VIEW posexplode(split(space(23), ' ')) t AS pos, val
),
synthetic_organic AS (
  SELECT
    'ORGANIC_TEST_PAIR' AS scenario,
    'BTCUSDT' AS symbol,
    CAST(1764000060000 AS BIGINT) + pos * 5000 AS trade_time_ms,
    CAST(900000100 + pos AS BIGINT) AS agg_trade_id,
    CAST(65000.00 + pos * 25.00 AS DECIMAL(38, 18)) AS price,
    CAST(0.1100 + pos * 0.0700 AS DECIMAL(38, 18)) AS qty,
    (pos = 4) AS is_buyer_maker
  FROM (SELECT 1 AS dummy) d
  LATERAL VIEW posexplode(split(space(4), ' ')) t AS pos, val
),
all_test_trades AS (
  SELECT * FROM synthetic_wash
  UNION ALL
  SELECT * FROM synthetic_organic
),
windowed AS (
  SELECT
    scenario,
    symbol,
    FROM_UNIXTIME(CAST(FLOOR(trade_time_ms / 60000) * 60 AS BIGINT)) AS window_start,
    price,
    qty,
    is_buyer_maker,
    COUNT(*) OVER (PARTITION BY scenario, FLOOR(trade_time_ms / 60000), qty) AS qty_repeat_cnt,
    ROW_NUMBER() OVER (PARTITION BY scenario, FLOOR(trade_time_ms / 60000) ORDER BY trade_time_ms ASC, agg_trade_id ASC) AS rn_asc,
    ROW_NUMBER() OVER (PARTITION BY scenario, FLOOR(trade_time_ms / 60000) ORDER BY trade_time_ms DESC, agg_trade_id DESC) AS rn_desc
  FROM all_test_trades
),
agg AS (
  SELECT
    scenario,
    symbol,
    window_start,
    COUNT(*) AS trade_count,
    MAX(CASE WHEN rn_asc = 1 THEN price END) AS open_price,
    MAX(CASE WHEN rn_desc = 1 THEN price END) AS close_price,
    AVG(CASE WHEN is_buyer_maker = FALSE THEN 1.0 ELSE 0.0 END) AS pct_aggressive_buyers,
    AVG(CASE WHEN qty_repeat_cnt > 1 THEN 1.0 ELSE 0.0 END) AS pct_repeated_size
  FROM windowed
  GROUP BY scenario, symbol, window_start
),
scored AS (
  SELECT
    scenario,
    trade_count,
    ROUND(((close_price - open_price) / open_price) * 100.0, 4) AS price_change_pct,
    ROUND(pct_aggressive_buyers, 2) AS pct_aggressive_buyers,
    ROUND(pct_repeated_size, 2) AS pct_repeated_size,
    (
      CASE WHEN trade_count >= 20 THEN 1 ELSE 0 END
      + CASE WHEN pct_repeated_size >= 0.30 THEN 1 ELSE 0 END
      + CASE WHEN ABS(pct_aggressive_buyers - 0.5) <= 0.05 THEN 1 ELSE 0 END
      + CASE WHEN trade_count >= 20 AND ABS(((close_price - open_price) / open_price) * 100.0) <= 0.01 THEN 1 ELSE 0 END
    ) AS anomaly_score
  FROM agg
)
SELECT
  scenario,
  trade_count,
  price_change_pct,
  pct_aggressive_buyers,
  pct_repeated_size,
  anomaly_score,
  CASE
    WHEN scenario = 'WASH_TEST_PAIR' AND anomaly_score = 4 THEN 'PASS (wash trading detectado 4/4)'
    WHEN scenario = 'ORGANIC_TEST_PAIR' AND anomaly_score = 0 THEN 'PASS (actividad normal 0/4)'
    ELSE 'FAIL'
  END AS validation_result
FROM scored
ORDER BY anomaly_score DESC;
