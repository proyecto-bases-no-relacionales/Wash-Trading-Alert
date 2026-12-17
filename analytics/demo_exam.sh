#!/usr/bin/env bash
# ==============================================================================
# Demo Rápida en Vivo para el Examen (~20 segundos)
# Muestra al profesor todas las capas corriendo: Docker + RAM, HDFS, RBAC y Hive
# ==============================================================================
set -euo pipefail
# Git Bash (Windows) convierte rutas como /tmp/x en C:/.../tmp/x al pasarlas a docker;
# esto lo desactiva. No tiene efecto en macOS/Linux.
export MSYS_NO_PATHCONV=1

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
NAMENODE_CONTAINER=${NAMENODE_CONTAINER:-proyecto-hdfs-namenode}
HIVE_CONTAINER=${HIVE_CONTAINER:-proyecto-hive-server2}

echo "=========================================================="
echo "1/4 Consumo de recursos de toda la arquitectura (16 nodos)"
echo "=========================================================="
docker stats --no-stream --format 'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}'

echo ""
echo "=========================================================="
echo "2/4 Estado de Hadoop HDFS (DataNodes activos + rutas)"
echo "=========================================================="
docker exec "$NAMENODE_CONTAINER" hdfs dfsadmin -report | grep -E "Live datanodes|DFS Used|Configured Capacity" | head -n 6
docker exec "$NAMENODE_CONTAINER" hdfs dfs -ls /proyecto/trades /proyecto/book /proyecto/static

echo ""
echo "=========================================================="
echo "3/4 Control de Accesos RBAC en MongoDB Sharded Cluster"
echo "=========================================================="
(cd "$ROOT_DIR/infrastructure" && ./test-access.sh)

echo ""
echo "=========================================================="
echo "4/4 Consultas en vivo sobre Apache Hive 4 (Parquet + Tez)"
echo "=========================================================="
for _ in $(seq 1 12); do
  if docker exec "$HIVE_CONTAINER" bash -c 'exec 3<>/dev/tcp/localhost/10000' >/dev/null 2>&1; then
    break
  fi
  sleep 5
done
docker exec "$HIVE_CONTAINER" beeline \
  -u "jdbc:hive2://localhost:10000/binance_analytics" -n hive -p hive \
  --silent=true --outputformat=table -e "
SHOW TABLES;
SELECT symbol, asset_name, category, market_cap_tier FROM static_token_metadata;
SELECT symbol, window_start, trade_count, ROUND(volume_usdt, 2) AS volume_usdt,
       ROUND(avg_spread_bps, 4) AS avg_spread_bps,
       ROUND(pct_repeated_size, 3) AS pct_repeated_size, anomaly_score
FROM features_1min
ORDER BY anomaly_score DESC, volume_usdt DESC
LIMIT 10;
"

echo ""
echo "=========================================================="
echo "Demo completada. UIs en vivo:"
echo " - Hadoop HDFS: http://localhost:9870"
echo " - HiveServer2: http://localhost:10002"
echo "=========================================================="
