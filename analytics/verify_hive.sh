#!/usr/bin/env bash
# ==============================================================================
# Verificación y Comprobación de Hive (RAW, Limpieza, Enriquecimiento y Features)
# Fase 6 y Fase 7: Hive e integración de datos
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
HIVE_CONTAINER=${HIVE_CONTAINER:-proyecto-hive-server2}

# Validar que hive-server2 esté corriendo
if ! docker ps --format '{{.Names}}' | grep -qx "$HIVE_CONTAINER"; then
  echo "Error: El contenedor '$HIVE_CONTAINER' no está en ejecución."
  echo "Inícialo primero con: docker compose -f analytics/docker-compose.hive.yml up -d --build"
  exit 1
fi

# Copiar scripts SQL al contenedor para evitar problemas de /dev/stdin con Beeline
docker cp "$SCRIPT_DIR/01_create_raw_tables.sql" "$HIVE_CONTAINER":/tmp/01_create_raw_tables.sql
docker cp "$SCRIPT_DIR/02_clean_and_transform.sql" "$HIVE_CONTAINER":/tmp/02_clean_and_transform.sql
trap 'docker exec -u 0 "$HIVE_CONTAINER" rm -f /tmp/01_create_raw_tables.sql /tmp/02_clean_and_transform.sql >/dev/null 2>&1 || true' EXIT

echo "=========================================================="
echo "1. Creando tablas RAW y dataset estático en Hive..."
echo "=========================================================="
docker exec "$HIVE_CONTAINER" beeline -u "jdbc:hive2://localhost:10000/default" -n hive -p hive \
  -f /tmp/01_create_raw_tables.sql

echo ""
echo "=========================================================="
echo "2. Comprobando conteos de datos en tablas RAW y estática..."
echo "=========================================================="
docker exec "$HIVE_CONTAINER" beeline -u "jdbc:hive2://localhost:10000/binance_analytics" -n hive -p hive --silent=true --outputformat=table -e "
SELECT 'raw_trades' AS tabla, COUNT(*) AS total_registros FROM raw_trades
UNION ALL
SELECT 'raw_book' AS tabla, COUNT(*) AS total_registros FROM raw_book
UNION ALL
SELECT 'static_token_metadata' AS tabla, COUNT(*) AS total_registros FROM static_token_metadata;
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
echo "4. Ejecutando limpieza, enriquecimiento y features_1min..."
echo "=========================================================="
docker exec "$HIVE_CONTAINER" beeline -u "jdbc:hive2://localhost:10000/binance_analytics" -n hive -p hive \
  -f /tmp/02_clean_and_transform.sql

echo ""
echo "=========================================================="
echo "5. Consultando métricas y anomaly_score (features_1min)..."
echo "=========================================================="
docker exec "$HIVE_CONTAINER" beeline -u "jdbc:hive2://localhost:10000/binance_analytics" -n hive -p hive --silent=true --outputformat=table -e "
SELECT symbol, category, window_start, trade_count, ROUND(volume_usdt, 2) AS volume_usdt,
       ROUND(price_change_pct, 4) AS price_change_pct, ROUND(avg_spread_bps, 4) AS avg_spread_bps,
       ROUND(pct_repeated_size, 3) AS pct_repeated_size, anomaly_score
FROM features_1min
ORDER BY anomaly_score DESC, window_start DESC
LIMIT 10;
"

echo ""
echo "¡Comprobación de Hive finalizada exitosamente!"
