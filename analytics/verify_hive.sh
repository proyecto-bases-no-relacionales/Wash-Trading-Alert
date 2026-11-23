#!/usr/bin/env bash
# ==============================================================================
# Verificación y Comprobación de Hive
# Fase 6: Hive e integración de datos
# ==============================================================================
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "=========================================================="
echo "1. Creando tablas RAW en Hive..."
echo "=========================================================="
docker exec -i hive-server2 beeline -u "jdbc:hive2://localhost:10000/default" -n hive -p hive \
  -f /dev/stdin < "$SCRIPT_DIR/01_create_raw_tables.sql"

echo ""
echo "=========================================================="
echo "2. Comprobando conteos de datos en tablas RAW..."
echo "=========================================================="
docker exec -i hive-server2 beeline -u "jdbc:hive2://localhost:10000/binance_analytics" -n hive -p hive --silent=true --outputformat=table -e "
SELECT 'raw_trades' AS tabla, COUNT(*) AS total_registros FROM raw_trades
UNION ALL
SELECT 'raw_book' AS tabla, COUNT(*) AS total_registros FROM raw_book;
"

echo ""
echo "=========================================================="
echo "3. Mostrando muestra de 5 registros de raw_trades..."
echo "=========================================================="
docker exec -i hive-server2 beeline -u "jdbc:hive2://localhost:10000/binance_analytics" -n hive -p hive --silent=true --outputformat=table -e "
SELECT * FROM raw_trades LIMIT 5;
"

echo ""
echo "=========================================================="
echo "4. Ejecutando transformaciones (clean_trades, clean_book, features_1min)..."
echo "=========================================================="
docker exec -i hive-server2 beeline -u "jdbc:hive2://localhost:10000/binance_analytics" -n hive -p hive \
  -f /dev/stdin < "$SCRIPT_DIR/02_clean_and_transform.sql"

echo ""
echo "=========================================================="
echo "5. Consultando métricas y anomaly_score (features_1min)..."
echo "=========================================================="
docker exec -i hive-server2 beeline -u "jdbc:hive2://localhost:10000/binance_analytics" -n hive -p hive --silent=true --outputformat=table -e "
SELECT symbol, window_start, trade_count, avg_price, volume_qty, pct_aggressive_buyers, pct_repeated_size, anomaly_score
FROM features_1min
ORDER BY window_start DESC
LIMIT 10;
"

echo ""
echo "¡Comprobación de Hive finalizada exitosamente!"
