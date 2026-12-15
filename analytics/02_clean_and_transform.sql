USE binance_analytics;

-- Formato columnar comprimido Parquet (Snappy) para capas Silver y Gold
SET parquet.compression=SNAPPY;

-- ==============================================================================
-- 1. Limpieza y tipado de trades (deduplicando por símbolo y aggregate trade id 'a')
-- ==============================================================================
DROP TABLE IF EXISTS clean_trades;

CREATE TABLE clean_trades
STORED AS PARQUET
AS
WITH parsed AS (
  SELECT
    jt.symbol AS symbol,
    CAST(jt.agg_trade_id_str AS BIGINT) AS agg_trade_id,
    CAST(jt.price_str AS DECIMAL(24, 8)) AS price,
    CAST(jt.qty_str AS DECIMAL(24, 8)) AS qty,
    CAST(jt.trade_time_str AS BIGINT) AS trade_time_ms,
    CAST(jt.event_time_str AS BIGINT) AS event_time_ms,
    CASE
      WHEN LOWER(jt.is_buyer_maker_str) = 'true' THEN TRUE
      WHEN LOWER(jt.is_buyer_maker_str) = 'false' THEN FALSE
      ELSE NULL
    END AS is_buyer_maker
  FROM raw_trades
  LATERAL VIEW json_tuple(raw_json, 's', 'a', 'p', 'q', 'T', 'E', 'm') jt AS
    symbol, agg_trade_id_str, price_str, qty_str, trade_time_str, event_time_str, is_buyer_maker_str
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
    symbol,
    agg_trade_id,
    MIN(price) AS price,
    MIN(qty) AS qty,
    MIN(trade_time_ms) AS trade_time_ms,
    MIN(event_time_ms) AS event_time_ms,
    MIN(is_buyer_maker) AS is_buyer_maker
  FROM filtered
  GROUP BY symbol, agg_trade_id
)
SELECT
  symbol,
  agg_trade_id,
  price,
  qty,
  trade_time_ms,
  event_time_ms,
  CASE
    WHEN event_time_ms IS NOT NULL THEN event_time_ms - trade_time_ms
    ELSE NULL
  END AS exchange_latency_ms,
  FROM_UNIXTIME(CAST(trade_time_ms / 1000 AS BIGINT)) AS trade_ts,
  is_buyer_maker
FROM dedup;

-- ==============================================================================
-- 2. Limpieza de book, cálculo de spread (ask - bid) y ventana de minuto
-- ==============================================================================
DROP TABLE IF EXISTS clean_book;

CREATE TABLE clean_book
STORED AS PARQUET
AS
WITH parsed_book AS (
  SELECT
    jb.symbol AS symbol,
    CAST(jb.update_id_str AS BIGINT) AS update_id,
    CAST(jb.best_bid_str AS DECIMAL(24, 8)) AS best_bid,
    CAST(jb.best_bid_qty_str AS DECIMAL(24, 8)) AS best_bid_qty,
    CAST(jb.best_ask_str AS DECIMAL(24, 8)) AS best_ask,
    CAST(jb.best_ask_qty_str AS DECIMAL(24, 8)) AS best_ask_qty,
    regexp_extract(
      jb.ingested_at_raw,
      '([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2})',
      1
    ) AS ingested_min_iso
  FROM raw_book
  LATERAL VIEW json_tuple(raw_json, 's', 'u', 'b', 'B', 'a', 'A', 'ingested_at') jb AS
    symbol, update_id_str, best_bid_str, best_bid_qty_str, best_ask_str, best_ask_qty_str, ingested_at_raw
  WHERE raw_json IS NOT NULL
)
SELECT
  symbol,
  update_id,
  best_bid,
  best_bid_qty,
  best_ask,
  best_ask_qty,
  best_ask - best_bid AS spread,
  (best_ask + best_bid) / 2 AS mid_price,
  CASE
    WHEN (best_ask + best_bid) > 0
      THEN ((best_ask - best_bid) / ((best_ask + best_bid) / 2)) * 10000
    ELSE NULL
  END AS spread_bps,
  CASE
    WHEN ingested_min_iso IS NOT NULL AND ingested_min_iso <> ''
      THEN CONCAT(REPLACE(ingested_min_iso, 'T', ' '), ':00')
    ELSE NULL
  END AS window_start
FROM parsed_book
WHERE symbol IS NOT NULL
  AND update_id IS NOT NULL
  AND best_bid > 0
  AND best_bid_qty >= 0
  AND best_ask_qty >= 0
  AND best_ask >= best_bid;

-- ==============================================================================
-- 3. Enriquecimiento: JOIN de clean_trades con dataset estático de metadatos
-- ==============================================================================
DROP TABLE IF EXISTS enriched_trades;

CREATE TABLE enriched_trades
STORED AS PARQUET
AS
SELECT
  t.symbol,
  t.agg_trade_id,
  t.price,
  t.qty,
  t.price * t.qty AS notional_usdt,
  t.trade_time_ms,
  t.event_time_ms,
  t.exchange_latency_ms,
  t.trade_ts,
  t.is_buyer_maker,
  m.base_asset,
  m.quote_asset,
  m.asset_name,
  m.network,
  m.category,
  m.market_cap_tier,
  m.tick_size,
  m.step_size
FROM clean_trades t
LEFT JOIN static_token_metadata m
  ON t.symbol = m.symbol;

-- ==============================================================================
-- 4. Transformación: features_1min (1 fila por activo y minuto + anomaly_score)
-- ==============================================================================
DROP TABLE IF EXISTS features_1min;

CREATE TABLE features_1min
STORED AS PARQUET
AS
WITH minute_trades AS (
  SELECT
    symbol,
    asset_name,
    category,
    market_cap_tier,
    FROM_UNIXTIME(CAST(FLOOR(trade_time_ms / 60000) * 60 AS BIGINT)) AS window_start,
    trade_time_ms,
    agg_trade_id,
    price,
    qty,
    notional_usdt,
    is_buyer_maker,
    COUNT(*) OVER (PARTITION BY symbol, FLOOR(trade_time_ms / 60000), qty) AS qty_repeat_cnt,
    ROW_NUMBER() OVER (PARTITION BY symbol, FLOOR(trade_time_ms / 60000) ORDER BY trade_time_ms ASC, agg_trade_id ASC) AS rn_asc,
    ROW_NUMBER() OVER (PARTITION BY symbol, FLOOR(trade_time_ms / 60000) ORDER BY trade_time_ms DESC, agg_trade_id DESC) AS rn_desc
  FROM enriched_trades
),
trade_agg AS (
  SELECT
    symbol,
    MAX(asset_name) AS asset_name,
    MAX(category) AS category,
    MAX(market_cap_tier) AS market_cap_tier,
    window_start,
    COUNT(*) AS trade_count,
    MAX(CASE WHEN rn_asc = 1 THEN price END) AS open_price,
    MAX(CASE WHEN rn_desc = 1 THEN price END) AS close_price,
    AVG(price) AS avg_price,
    MIN(price) AS min_price,
    MAX(price) AS max_price,
    SUM(qty) AS volume_qty,
    SUM(notional_usdt) AS volume_usdt,
    AVG(CASE WHEN is_buyer_maker = FALSE THEN 1.0 ELSE 0.0 END) AS pct_aggressive_buyers,
    AVG(CASE WHEN qty_repeat_cnt > 1 THEN 1.0 ELSE 0.0 END) AS pct_repeated_size
  FROM minute_trades
  GROUP BY symbol, window_start
),
book_agg AS (
  SELECT
    symbol,
    window_start,
    COUNT(*) AS book_updates,
    AVG(spread) AS avg_spread,
    AVG(spread_bps) AS avg_spread_bps
  FROM clean_book
  WHERE window_start IS NOT NULL
  GROUP BY symbol, window_start
),
joined AS (
  SELECT
    t.symbol,
    t.asset_name,
    t.category,
    t.market_cap_tier,
    t.window_start,
    t.trade_count,
    t.open_price,
    t.close_price,
    t.avg_price,
    t.min_price,
    t.max_price,
    t.close_price - t.open_price AS price_change,
    CASE
      WHEN t.open_price > 0 THEN ((t.close_price - t.open_price) / t.open_price) * 100.0
      ELSE 0.0
    END AS price_change_pct,
    t.volume_qty,
    t.volume_usdt,
    t.pct_aggressive_buyers,
    t.pct_repeated_size,
    b.book_updates,
    b.avg_spread,
    b.avg_spread_bps,
    b.avg_spread - LAG(b.avg_spread) OVER (PARTITION BY t.symbol ORDER BY t.window_start) AS spread_change
  FROM trade_agg t
  LEFT JOIN book_agg b
    ON t.symbol = b.symbol
   AND t.window_start = b.window_start
)
SELECT
  symbol,
  asset_name,
  category,
  market_cap_tier,
  window_start,
  trade_count,
  open_price,
  close_price,
  avg_price,
  min_price,
  max_price,
  price_change,
  price_change_pct,
  volume_qty,
  volume_usdt,
  pct_aggressive_buyers,
  pct_repeated_size,
  book_updates,
  avg_spread,
  avg_spread_bps,
  spread_change,
  (
    CASE WHEN trade_count >= 20 THEN 1 ELSE 0 END
    + CASE WHEN pct_repeated_size >= 0.30 THEN 1 ELSE 0 END
    + CASE WHEN ABS(pct_aggressive_buyers - 0.5) <= 0.05 THEN 1 ELSE 0 END
    + CASE WHEN trade_count >= 20 AND ABS(price_change_pct) <= 0.01 THEN 1 ELSE 0 END
  ) AS anomaly_score
FROM joined;
