#!/usr/bin/env bash
# ==============================================================================
# Orquestador único del pipeline analítico (Fases 6, 7 y 8)
# Uso:
#   ./analytics/run_pipeline.sh            # Ejecuta exportación -> Hive -> análisis + gráficas
#   ./analytics/run_pipeline.sh --validate # Además corre validación sintética de wash trading
# ==============================================================================
set -euo pipefail
# Git Bash (Windows) convierte rutas como /tmp/x en C:/.../tmp/x al pasarlas a docker;
# esto lo desactiva. No tiene efecto en macOS/Linux.
export MSYS_NO_PATHCONV=1
# Con la conversión desactivada, las rutas del host para `docker cp` se pasan en formato
# Windows (C:/...) explícitamente; en macOS/Linux la ruta queda igual.
host_path() { if command -v cygpath >/dev/null 2>&1; then cygpath -m "$1"; else printf '%s' "$1"; fi; }

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
NAMENODE_CONTAINER=${NAMENODE_CONTAINER:-proyecto-hdfs-namenode}
HIVE_CONTAINER=${HIVE_CONTAINER:-proyecto-hive-server2}
RUN_VALIDATE=false

for arg in "$@"; do
  case "$arg" in
    --validate) RUN_VALIDATE=true ;;
    *)
      echo "Uso: $0 [--validate]"
      exit 1
      ;;
  esac
done

echo "=========================================================="
echo "0/4 Verificando servicios requeridos (MongoDB, HDFS, Hive)"
echo "=========================================================="

if ! docker info >/dev/null 2>&1; then
  echo "Error: Docker Desktop no está corriendo."
  exit 1
fi

# Verificar mongos
if ! docker compose -f "$ROOT_DIR/infrastructure/docker-compose.yml" ps --status running --services 2>/dev/null | grep -qx "mongos"; then
  echo "Error: El router MongoDB (mongos) no está activo."
  echo "Inícialo con: cd infrastructure && docker compose up -d"
  exit 1
fi

# Verificar NameNode
if ! docker ps --format '{{.Names}}' | grep -qx "$NAMENODE_CONTAINER"; then
  echo "Error: El contenedor NameNode '$NAMENODE_CONTAINER' no está activo."
  echo "Inícialo con: docker compose -f hadoop/docker-compose.yml up -d"
  exit 1
fi

# Verificar HiveServer2 y esperar a que el puerto 10000 responda (hasta 90s)
if ! docker ps --format '{{.Names}}' | grep -qx "$HIVE_CONTAINER"; then
  echo "Error: El contenedor '$HIVE_CONTAINER' no está activo."
  echo "Inícialo con: docker compose -f analytics/docker-compose.hive.yml up -d --build"
  exit 1
fi

echo "Esperando a que HiveServer2 acepte conexiones en el puerto 10000..."
READY=false
for _ in $(seq 1 30); do
  if docker exec "$HIVE_CONTAINER" bash -c 'exec 3<>/dev/tcp/localhost/10000' >/dev/null 2>&1; then
    READY=true
    break
  fi
  sleep 5
done

if [ "$READY" != "true" ]; then
  echo "Error: HiveServer2 no respondió en el puerto 10000 tras 150 segundos."
  echo "Revisa logs con: docker logs $HIVE_CONTAINER --tail 50"
  exit 1
fi
echo "Todos los servicios están activos y listos."

echo ""
echo "=========================================================="
echo "1/4 Exportando MongoDB + dataset estático hacia HDFS..."
echo "=========================================================="
"$SCRIPT_DIR/export_to_hdfs.sh"

# En equipos con poca RAM en Docker (<5.5 GiB), detener temporalmente MongoDB
# tras exportar libera ~1.1 GiB para Hive/Tez y se reactiva al terminar.
DOCKER_MEM_BYTES=$(docker info --format '{{.MemTotal}}' 2>/dev/null || echo "0")
MONGO_PAUSED=false
restore_mongo() {
  if [ "$MONGO_PAUSED" = "true" ]; then
    echo ""
    echo "Reactivando clúster MongoDB..."
    docker compose -f "$ROOT_DIR/infrastructure/docker-compose.yml" start >/dev/null
  fi
}
trap restore_mongo EXIT

if [ "$DOCKER_MEM_BYTES" -gt 0 ] && [ "$DOCKER_MEM_BYTES" -lt 5905580032 ]; then
  echo ""
  echo "Memoria Docker < 5.5 GiB detectada: pausando MongoDB temporalmente para Hive..."
  docker compose -f "$ROOT_DIR/infrastructure/docker-compose.yml" stop
  MONGO_PAUSED=true
fi

echo ""
echo "=========================================================="
echo "2/4 Creando tablas RAW, limpieza, enriquecimiento y Parquet..."
echo "=========================================================="
"$SCRIPT_DIR/verify_hive.sh"

echo ""
echo "=========================================================="
echo "3/4 Ejecutando consultas analíticas Q1-Q7 y generando gráficas..."
echo "=========================================================="
"$SCRIPT_DIR/run_analysis.sh"

if [ "$RUN_VALIDATE" = "true" ]; then
  echo ""
  echo "=========================================================="
  echo "4/4 Ejecutando validación sintética de wash trading..."
  echo "=========================================================="
  docker cp "$(host_path "$SCRIPT_DIR/04_validate_wash_trading.sql")" "$HIVE_CONTAINER":/tmp/04_validate_wash_trading.sql
  docker exec -e HADOOP_CLIENT_OPTS="-Xmx128m" "$HIVE_CONTAINER" beeline \
    -u "jdbc:hive2://localhost:10000/binance_analytics" \
    -n hive -p hive \
    --silent=true \
    --outputformat=table \
    -f /tmp/04_validate_wash_trading.sql
  docker exec -u 0 "$HIVE_CONTAINER" rm -f /tmp/04_validate_wash_trading.sql >/dev/null 2>&1 || true
fi

echo ""
echo "=========================================================="
echo "¡Pipeline analítico end-to-end finalizado con éxito!"
echo " - CSVs:   analytics/results/"
echo " - Charts: docs/charts/"
echo " - Linaje: docs/data_lineage.md"
echo "=========================================================="
