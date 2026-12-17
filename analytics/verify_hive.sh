#!/usr/bin/env bash
# ==============================================================================
# Verificación y Comprobación de Hive (RAW, Limpieza, Enriquecimiento y Features)
# Optimizado para minimizar arranques de JVM de Beeline (2 sesiones en vez de 5)
# ==============================================================================
set -euo pipefail
# Git Bash (Windows) convierte rutas como /tmp/x en C:/.../tmp/x al pasarlas a docker;
# esto lo desactiva. No tiene efecto en macOS/Linux.
export MSYS_NO_PATHCONV=1
# Con la conversión desactivada, las rutas del host para `docker cp` se pasan en formato
# Windows (C:/...) explícitamente; en macOS/Linux la ruta queda igual.
host_path() { if command -v cygpath >/dev/null 2>&1; then cygpath -m "$1"; else printf '%s' "$1"; fi; }

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
HIVE_CONTAINER=${HIVE_CONTAINER:-proyecto-hive-server2}

if ! docker ps --format '{{.Names}}' | grep -qx "$HIVE_CONTAINER"; then
  echo "Error: El contenedor '$HIVE_CONTAINER' no está en ejecución."
  echo "Inícialo primero con: docker compose -f analytics/docker-compose.hive.yml up -d --build"
  exit 1
fi

TMP_RAW="$(mktemp)"
TMP_TRF="$(mktemp)"
trap 'rm -f "$TMP_RAW" "$TMP_TRF"; docker exec -u 0 "$HIVE_CONTAINER" rm -f /tmp/verify_raw.sql /tmp/verify_transform.sql >/dev/null 2>&1 || true' EXIT

cat "$SCRIPT_DIR/01_create_raw_tables.sql" > "$TMP_RAW"
cat <<'EOF' >> "$TMP_RAW"

SELECT 'static_token_metadata' AS tabla, COUNT(*) AS total_registros FROM static_token_metadata;
SELECT * FROM raw_trades LIMIT 5;
EOF

cat "$SCRIPT_DIR/02_clean_and_transform.sql" > "$TMP_TRF"
cat <<'EOF' >> "$TMP_TRF"

SELECT 'clean_trades' AS tabla, COUNT(*) AS total_registros FROM clean_trades
UNION ALL
SELECT 'clean_book' AS tabla, COUNT(*) AS total_registros FROM clean_book
UNION ALL
SELECT 'features_1min' AS tabla, COUNT(*) AS total_registros FROM features_1min;

SELECT symbol, category, window_start, trade_count, ROUND(volume_usdt, 2) AS volume_usdt,
       ROUND(price_change_pct, 4) AS price_change_pct, ROUND(avg_spread_bps, 4) AS avg_spread_bps,
       ROUND(pct_repeated_size, 3) AS pct_repeated_size, anomaly_score
FROM features_1min
ORDER BY anomaly_score DESC, window_start DESC
LIMIT 10;
EOF

chmod 644 "$TMP_RAW" "$TMP_TRF"
docker cp "$(host_path "$TMP_RAW")" "$HIVE_CONTAINER":/tmp/verify_raw.sql
docker cp "$(host_path "$TMP_TRF")" "$HIVE_CONTAINER":/tmp/verify_transform.sql

echo "=========================================================="
echo "1/2 Creando tablas RAW + verificando conteos y muestra..."
echo "=========================================================="
docker exec -e HADOOP_CLIENT_OPTS="-Xmx128m" "$HIVE_CONTAINER" beeline \
  -u "jdbc:hive2://localhost:10000/default" -n hive -p hive \
  --silent=true --outputformat=table \
  -f /tmp/verify_raw.sql

echo ""
echo "=========================================================="
echo "2/2 Ejecutando limpieza, enriquecimiento, Parquet y preview..."
echo "=========================================================="
docker exec -e HADOOP_CLIENT_OPTS="-Xmx128m" "$HIVE_CONTAINER" beeline \
  -u "jdbc:hive2://localhost:10000/binance_analytics" -n hive -p hive \
  --silent=true --outputformat=table \
  -f /tmp/verify_transform.sql

echo ""
echo "¡Comprobación de Hive finalizada exitosamente!"
