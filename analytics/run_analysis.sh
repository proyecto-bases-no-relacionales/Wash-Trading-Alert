#!/usr/bin/env bash
# ==============================================================================
# Ejecución de Consultas Analíticas (Fase 8) y Generación de Gráficas
# Exporta resultados clave en CSV y genera gráficas PNG en docs/charts/
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
HIVE_CONTAINER=${HIVE_CONTAINER:-proyecto-hive-server2}
RESULTS_DIR="$SCRIPT_DIR/results"
mkdir -p "$RESULTS_DIR"

if ! docker ps --format '{{.Names}}' | grep -qx "$HIVE_CONTAINER"; then
  echo "Error: El contenedor '$HIVE_CONTAINER' no está en ejecución."
  echo "Inícialo primero con: docker compose -f analytics/docker-compose.hive.yml up -d --build"
  exit 1
fi

run_csv_query() {
  local name="$1"
  local sql="$2"
  echo " -> Ejecutando $name..."
  docker exec "$HIVE_CONTAINER" beeline \
    -u "jdbc:hive2://localhost:10000/binance_analytics" \
    -n hive -p hive \
    --silent=true \
    --showHeader=true \
    --outputformat=csv2 \
    -e "$sql" > "$RESULTS_DIR/${name}.csv"
}

echo "=========================================================="
echo "1/3 Exportando resultados analíticos desde Hive..."
echo "=========================================================="

run_csv_query "q1_top_suspicious_minutes" "
WITH ranked AS (
  SELECT symbol, asset_name, window_start, trade_count,
         ROUND(volume_usdt, 2) AS volume_usdt,
         ROUND(price_change_pct, 5) AS price_change_pct,
         ROUND(pct_aggressive_buyers, 4) AS pct_aggressive_buyers,
         ROUND(pct_repeated_size, 4) AS pct_repeated_size,
         anomaly_score,
         ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY anomaly_score DESC, pct_repeated_size DESC, volume_usdt DESC) AS rn
  FROM features_1min
)
SELECT symbol, asset_name, window_start, trade_count, volume_usdt, price_change_pct, pct_aggressive_buyers, pct_repeated_size, anomaly_score
FROM ranked WHERE rn <= 5 ORDER BY symbol, anomaly_score DESC, volume_usdt DESC;
"

run_csv_query "q4_hourly_anomalies" "
SELECT HOUR(window_start) AS hour_utc,
       COUNT(*) AS total_windows,
       SUM(trade_count) AS total_trades,
       ROUND(SUM(volume_usdt), 2) AS total_volume_usdt,
       ROUND(AVG(pct_repeated_size), 4) AS avg_pct_repeated_size,
       ROUND(AVG(anomaly_score), 3) AS avg_anomaly_score,
       SUM(CASE WHEN anomaly_score >= 3 THEN 1 ELSE 0 END) AS high_alert_windows
FROM features_1min
GROUP BY HOUR(window_start)
ORDER BY hour_utc ASC;
"

run_csv_query "q5_volume_quality_ranking" "
SELECT symbol,
       MAX(asset_name) AS asset_name,
       MAX(category) AS category,
       MAX(market_cap_tier) AS market_cap_tier,
       COUNT(*) AS total_minutes,
       SUM(trade_count) AS total_trades,
       ROUND(SUM(volume_usdt), 2) AS total_volume_usdt,
       ROUND(AVG(pct_repeated_size) * 100, 2) AS avg_repeated_size_pct,
       ROUND(AVG(anomaly_score), 3) AS avg_anomaly_score,
       ROUND(SUM(CASE WHEN anomaly_score >= 3 THEN 1.0 ELSE 0.0 END) / COUNT(*) * 100, 2) AS pct_suspicious_minutes,
       ROUND(100.0 - (AVG(anomaly_score) / 4.0 * 100.0), 2) AS volume_quality_index
FROM features_1min
GROUP BY symbol
ORDER BY volume_quality_index DESC;
"

run_csv_query "q6_spread_vs_anomalies" "
SELECT symbol,
       MAX(asset_name) AS asset_name,
       ROUND(AVG(avg_spread), 6) AS avg_spread_usdt,
       ROUND(AVG(avg_spread_bps), 4) AS avg_spread_bps,
       ROUND(AVG(ABS(price_change_pct)), 5) AS avg_abs_price_change_pct,
       ROUND(AVG(anomaly_score), 3) AS avg_anomaly_score,
       SUM(trade_count) AS total_trades
FROM features_1min
GROUP BY symbol
ORDER BY avg_spread_bps ASC;
"

echo " -> Ejecutando q7_data_lineage_sample (TSV)..."
docker exec "$HIVE_CONTAINER" beeline \
  -u "jdbc:hive2://localhost:10000/binance_analytics" \
  -n hive -p hive \
  --silent=true \
  --showHeader=true \
  --outputformat=tsv2 \
  -e "
WITH sample_event AS (
  SELECT e.symbol, e.agg_trade_id,
         FROM_UNIXTIME(CAST(FLOOR(e.trade_time_ms / 60000) * 60 AS BIGINT)) AS window_start
  FROM enriched_trades e
  JOIN features_1min f
    ON e.symbol = f.symbol
   AND FROM_UNIXTIME(CAST(FLOOR(e.trade_time_ms / 60000) * 60 AS BIGINT)) = f.window_start
  ORDER BY f.anomaly_score DESC, e.trade_time_ms DESC
  LIMIT 1
)
SELECT s.symbol, s.agg_trade_id, r.raw_json AS layer1_raw_json,
       c.price AS layer2_clean_price, c.qty AS layer2_clean_qty,
       c.trade_ts AS layer2_clean_ts, c.is_buyer_maker AS layer2_clean_buyer_maker,
       e.asset_name AS layer3_enriched_asset, e.category AS layer3_enriched_category,
       ROUND(e.notional_usdt, 4) AS layer3_enriched_notional_usdt,
       f.window_start AS layer4_feature_window, f.trade_count AS layer4_trade_count,
       ROUND(f.pct_repeated_size, 4) AS layer4_pct_repeated_size, f.anomaly_score AS layer4_anomaly_score
FROM sample_event s
JOIN raw_trades r
  ON get_json_object(r.raw_json, '$.s') = s.symbol
 AND CAST(get_json_object(r.raw_json, '$.a') AS BIGINT) = s.agg_trade_id
JOIN clean_trades c ON c.symbol = s.symbol AND c.agg_trade_id = s.agg_trade_id
JOIN enriched_trades e ON e.symbol = s.symbol AND e.agg_trade_id = s.agg_trade_id
JOIN features_1min f ON f.symbol = s.symbol AND f.window_start = s.window_start
LIMIT 1;
" > "$RESULTS_DIR/q7_data_lineage_sample.tsv"

echo ""
echo "=========================================================="
echo "2/3 Ejecutando batería completa 03_analytical_queries.sql..."
echo "=========================================================="
docker cp "$SCRIPT_DIR/03_analytical_queries.sql" "$HIVE_CONTAINER":/tmp/03_analytical_queries.sql
trap 'docker exec -u 0 "$HIVE_CONTAINER" rm -f /tmp/03_analytical_queries.sql >/dev/null 2>&1 || true' EXIT
docker exec "$HIVE_CONTAINER" beeline \
  -u "jdbc:hive2://localhost:10000/binance_analytics" \
  -n hive -p hive \
  --silent=true \
  --outputformat=table \
  -f /tmp/03_analytical_queries.sql

echo ""
echo "=========================================================="
echo "3/3 Generando gráficas en docs/charts/..."
echo "=========================================================="
PYTHON_BIN="python3"
if [ -x "$SCRIPT_DIR/../.venv/bin/python3" ]; then
  PYTHON_BIN="$SCRIPT_DIR/../.venv/bin/python3"
fi

if "$PYTHON_BIN" -c "import matplotlib" >/dev/null 2>&1; then
  "$PYTHON_BIN" "$SCRIPT_DIR/generate_charts.py"
else
  echo "Aviso: matplotlib no está instalado. Instálalo con 'pip install matplotlib' y corre:"
  echo "  python3 analytics/generate_charts.py"
fi

echo ""
echo "¡Análisis completado! CSVs guardados en $RESULTS_DIR"
