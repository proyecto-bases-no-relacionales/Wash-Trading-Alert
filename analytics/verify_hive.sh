#!/usr/bin/env bash
# ==============================================================================
# Verificación y Comprobación de Hive
# Fase 6: Hive e integración de datos
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
HIVE_CONTAINER=${HIVE_CONTAINER:-hive-server2}

# Validar que hive-server2 esté corriendo
if ! docker ps --format '{{.Names}}' | grep -qx "$HIVE_CONTAINER"; then
  echo "Error: El contenedor '$HIVE_CONTAINER' no está en ejecución."
  echo "Inícialo primero con: docker compose -f analytics/docker-compose.hive.yml up -d --build"
  exit 1
fi

# Copiar scripts SQL al contenedor para evitar problemas de /dev/stdin con Beeline
docker cp "$SCRIPT_DIR/01_create_raw_tables.sql" "$HIVE_CONTAINER":/tmp/01_create_raw_tables.sql
docker cp "$SCRIPT_DIR/02_clean_and_transform.sql" "$HIVE_CONTAINER":/tmp/02_clean_and_transform.sql
trap 'docker exec "$HIVE_CONTAINER" rm -f /tmp/01_create_raw_tables.sql /tmp/02_clean_and_transform.sql >/dev/null 2>&1 || true' EXIT

echo "=========================================================="
echo "1. Creando tablas RAW en Hive..."
echo "=========================================================="
docker exec "$HIVE_CONTAINER" beeline -u "jdbc:hive2://localhost:10000/default" -n hive -p hive \
  -f /tmp/01_create_raw_tables.sql

echo ""
echo "=========================================================="
echo "2. Comprobando conteos de datos en tablas RAW..."
echo "=========================================================="
docker exec "$HIVE_CONTAINER" beeline -u "jdbc:hive2://localhost:10000/binance_analytics" -n hive -p hive --silent=true --outputformat=table -e "
SELECT 'raw_trades' AS tabla, COUNT(*) AS total_registros FROM raw_trades
UNION ALL
SELECT 'raw_book' AS tabla, COUNT(*) AS total_registros FROM raw_book;
"

echo ""
echo "=========================================================="
echo "3. Mostrando muestra de 5 registros de raw_trades..."
echo "=========================================================="
docker exec "$HIVE_CONTAINER" beeline -u "jdbc:hive2://localhost:10000/binance_analytics" -n hive -p hive --silent=true --outputformat=table -e "
SELECT * FROM raw_trades LIMIT 5;
"

echo ""
echo "=========================================================="
echo "4. Ejecutando transformaciones (clean_trades, clean_book, features_1min)..."
echo "=========================================================="
docker exec "$HIVE_CONTAINER" beeline -u "jdbc:hive2://localhost:10000/binance_analytics" -n hive -p hive \
  -f /tmp/02_clean_and_transform.sql

echo ""
echo "=========================================================="
echo "5. Consultando métricas y anomaly_score (features_1min)..."
echo "=========================================================="
docker exec "$HIVE_CONTAINER" beeline -u "jdbc:hive2://localhost:10000/binance_analytics" -n hive -p hive --silent=true --outputformat=table -e "
SELECT symbol, window_start, trade_count, avg_price, volume_qty, pct_aggressive_buyers, pct_repeated_size, anomaly_score
FROM features_1min
ORDER BY window_start DESC
LIMIT 10;
"

echo ""
echo "¡Comprobación de Hive finalizada exitosamente!"
