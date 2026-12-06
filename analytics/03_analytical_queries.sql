-- ==============================================================================
-- Fase 8: Consultas Analíticas Complejas y Demo de Linaje de Datos
-- Base de datos: binance_analytics
-- ==============================================================================
USE binance_analytics;

-- ------------------------------------------------------------------------------
-- Q1: Top 5 minutos más sospechosos por activo (funciones de ventana)
-- ------------------------------------------------------------------------------
WITH ranked AS (
  SELECT
    symbol,
    asset_name,
    window_start,
    trade_count,
    ROUND(volume_usdt, 2) AS volume_usdt,
    ROUND(price_change_pct, 5) AS price_change_pct,
    ROUND(pct_aggressive_buyers, 4) AS pct_aggressive_buyers,
    ROUND(pct_repeated_size, 4) AS pct_repeated_size,
    anomaly_score,
    ROW_NUMBER() OVER (
      PARTITION BY symbol
      ORDER BY anomaly_score DESC, pct_repeated_size DESC, volume_usdt DESC
    ) AS rn
  FROM features_1min
)
SELECT
  symbol,
  asset_name,
  window_start,
  trade_count,
  volume_usdt,
  price_change_pct,
  pct_aggressive_buyers,
  pct_repeated_size,
  anomaly_score
FROM ranked
WHERE rn <= 5
ORDER BY symbol, anomaly_score DESC, volume_usdt DESC;

-- ------------------------------------------------------------------------------
-- Q2: Tamaños de operación (qty) más repetidos por activo (detección de bots)
-- ------------------------------------------------------------------------------
WITH size_freq AS (
  SELECT
    symbol,
    qty,
    COUNT(*) AS occurrences,
    SUM(notional_usdt) AS total_usdt,
    ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY COUNT(*) DESC, SUM(notional_usdt) DESC) AS rn
  FROM enriched_trades
  GROUP BY symbol, qty
)
SELECT
  symbol,
  qty,
  occurrences,
  ROUND(total_usdt, 2) AS total_usdt
FROM size_freq
WHERE rn <= 5
ORDER BY symbol, occurrences DESC;

-- ------------------------------------------------------------------------------
-- Q3: Alto volumen con impacto de precio casi nulo (señal clásica de wash trading)
--     Compara el volumen de cada minuto contra el promedio del propio activo
-- ------------------------------------------------------------------------------
WITH with_baseline AS (
  SELECT
    symbol,
    window_start,
    trade_count,
    volume_usdt,
    AVG(volume_usdt) OVER (PARTITION BY symbol) AS avg_symbol_volume_usdt,
    price_change_pct,
    pct_repeated_size,
    anomaly_score
  FROM features_1min
)
SELECT
  symbol,
  window_start,
  trade_count,
  ROUND(volume_usdt, 2) AS volume_usdt,
  ROUND(avg_symbol_volume_usdt, 2) AS avg_symbol_volume_usdt,
  ROUND(volume_usdt / NULLIF(avg_symbol_volume_usdt, 0), 2) AS volume_vs_avg_ratio,
  ROUND(price_change_pct, 5) AS price_change_pct,
  ROUND(pct_repeated_size, 4) AS pct_repeated_size,
  anomaly_score
FROM with_baseline
WHERE volume_usdt >= avg_symbol_volume_usdt
  AND ABS(price_change_pct) <= 0.01
ORDER BY volume_vs_avg_ratio DESC
LIMIT 20;

-- ------------------------------------------------------------------------------
-- Q4: Evolución de anomaly_score y actividad por hora del día (UTC)
-- ------------------------------------------------------------------------------
SELECT
  HOUR(window_start) AS hour_utc,
  COUNT(*) AS total_windows,
  SUM(trade_count) AS total_trades,
  ROUND(SUM(volume_usdt), 2) AS total_volume_usdt,
  ROUND(AVG(pct_repeated_size), 4) AS avg_pct_repeated_size,
  ROUND(AVG(anomaly_score), 3) AS avg_anomaly_score,
  SUM(CASE WHEN anomaly_score >= 3 THEN 1 ELSE 0 END) AS high_alert_windows
FROM features_1min
GROUP BY HOUR(window_start)
ORDER BY hour_utc ASC;

-- ------------------------------------------------------------------------------
-- Q5: Ranking de calidad de volumen por activo (con contexto de enriquecimiento)
-- ------------------------------------------------------------------------------
SELECT
  symbol,
  MAX(asset_name) AS asset_name,
  MAX(category) AS category,
  MAX(market_cap_tier) AS market_cap_tier,
  COUNT(*) AS total_minutes,
  SUM(trade_count) AS total_trades,
  ROUND(SUM(volume_usdt), 2) AS total_volume_usdt,
  ROUND(AVG(pct_repeated_size) * 100, 2) AS avg_repeated_size_pct,
  ROUND(AVG(anomaly_score), 3) AS avg_anomaly_score,
  ROUND(
    SUM(CASE WHEN anomaly_score >= 3 THEN 1.0 ELSE 0.0 END) / COUNT(*) * 100,
    2
  ) AS pct_suspicious_minutes,
  ROUND(
    100.0 - (AVG(anomaly_score) / 4.0 * 100.0),
    2
  ) AS volume_quality_index
FROM features_1min
GROUP BY symbol
ORDER BY volume_quality_index DESC;

-- ------------------------------------------------------------------------------
-- Q6: Relación entre spread del libro de órdenes (bps), volatilidad y anomalías
-- ------------------------------------------------------------------------------
SELECT
  f.symbol,
  MAX(f.asset_name) AS asset_name,
  ROUND(AVG(f.avg_spread), 6) AS avg_spread_usdt,
  ROUND(AVG(f.avg_spread_bps), 4) AS avg_spread_bps,
  ROUND(AVG(ABS(f.price_change_pct)), 5) AS avg_abs_price_change_pct,
  ROUND(AVG(f.anomaly_score), 3) AS avg_anomaly_score,
  SUM(f.trade_count) AS total_trades
FROM features_1min f
GROUP BY f.symbol
ORDER BY avg_spread_bps ASC;

-- ------------------------------------------------------------------------------
-- Q7: Demo de Linaje de Datos (Raw -> Clean -> Enriched -> Features 1min)
--     Selecciona un evento real de un minuto con anomaly_score alto y muestra su
--     transformación paso a paso a través de las 4 capas.
-- ------------------------------------------------------------------------------
WITH sample_event AS (
  SELECT
    e.symbol,
    e.agg_trade_id,
    FROM_UNIXTIME(CAST(FLOOR(e.trade_time_ms / 60000) * 60 AS BIGINT)) AS window_start
  FROM enriched_trades e
  JOIN features_1min f
    ON e.symbol = f.symbol
   AND FROM_UNIXTIME(CAST(FLOOR(e.trade_time_ms / 60000) * 60 AS BIGINT)) = f.window_start
  ORDER BY f.anomaly_score DESC, e.trade_time_ms DESC
  LIMIT 1
)
SELECT
  s.symbol,
  s.agg_trade_id,
  r.raw_json AS layer1_raw_json,
  c.price AS layer2_clean_price,
  c.qty AS layer2_clean_qty,
  c.trade_ts AS layer2_clean_ts,
  c.is_buyer_maker AS layer2_clean_buyer_maker,
  e.asset_name AS layer3_enriched_asset,
  e.category AS layer3_enriched_category,
  ROUND(e.notional_usdt, 4) AS layer3_enriched_notional_usdt,
  f.window_start AS layer4_feature_window,
  f.trade_count AS layer4_trade_count,
  ROUND(f.pct_repeated_size, 4) AS layer4_pct_repeated_size,
  f.anomaly_score AS layer4_anomaly_score
FROM sample_event s
JOIN raw_trades r
  ON get_json_object(r.raw_json, '$.s') = s.symbol
 AND CAST(get_json_object(r.raw_json, '$.a') AS BIGINT) = s.agg_trade_id
JOIN clean_trades c
  ON c.symbol = s.symbol
 AND c.agg_trade_id = s.agg_trade_id
JOIN enriched_trades e
  ON e.symbol = s.symbol
 AND e.agg_trade_id = s.agg_trade_id
JOIN features_1min f
  ON f.symbol = s.symbol
 AND f.window_start = s.window_start
LIMIT 1;
