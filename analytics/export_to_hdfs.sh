#!/usr/bin/env bash
# ==============================================================================
# Script de Exportación de MongoDB y Carga a HDFS (incluye dataset estático)
# Fase 6 y Fase 7: Hive e integración de datos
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

# 1. Cargar credenciales desde .env (tolerando finales de línea CRLF de Windows).
#    eval y no `source <(...)`: macOS trae bash 3.2, donde source de una sustitución de procesos no carga nada.
if [ -f "$ROOT_DIR/.env" ]; then
  # shellcheck disable=SC1090
  eval "$(tr -d '\r' < "$ROOT_DIR/.env")"
else
  echo "Error: No se encontró el archivo .env en $ROOT_DIR"
  exit 1
fi

ANALYST_USER=${ANALYST_USER:-analyst}
ANALYST_PASS=${ANALYST_PASS:-change_me_analyst}
NAMENODE_CONTAINER=${NAMENODE_CONTAINER:-proyecto-hdfs-namenode}
MONGO_COMPOSE_FILE="$ROOT_DIR/infrastructure/docker-compose.yml"
STATIC_METADATA_FILE="$SCRIPT_DIR/data/token_metadata.csv"
OUTPUT_DIR="$SCRIPT_DIR/data_export"
mkdir -p "$OUTPUT_DIR"

TRADES_FILE="$OUTPUT_DIR/trades.json"
BOOK_FILE="$OUTPUT_DIR/book.json"

# Validar que el contenedor NameNode esté corriendo
if ! docker ps --format '{{.Names}}' | grep -qx "$NAMENODE_CONTAINER"; then
  echo "Error: El contenedor NameNode '$NAMENODE_CONTAINER' no está en ejecución."
  echo "Inícialo primero con: docker compose -f hadoop/docker-compose.yml up -d"
  exit 1
fi

if [ ! -f "$STATIC_METADATA_FILE" ]; then
  echo "Error: No se encontró el dataset estático en $STATIC_METADATA_FILE"
  exit 1
fi

echo "=========================================================="
echo "1/4 Exportando datos desde MongoDB (usuario: $ANALYST_USER)..."
echo "=========================================================="

# Usar mongoexport local o el incluido en el contenedor mongos (imagen oficial mongo:7)
if command -v mongoexport >/dev/null 2>&1; then
  mongoexport --uri="mongodb://${ANALYST_USER}:${ANALYST_PASS}@localhost:27017/binance?authSource=admin" \
    --collection=trades --out="$TRADES_FILE"
  mongoexport --uri="mongodb://${ANALYST_USER}:${ANALYST_PASS}@localhost:27017/binance?authSource=admin" \
    --collection=book --out="$BOOK_FILE"
else
  echo "mongoexport no encontrado en host local. Ejecutando mongoexport desde el contenedor mongos..."
  docker compose -f "$MONGO_COMPOSE_FILE" exec -T mongos \
    mongoexport --uri="mongodb://${ANALYST_USER}:${ANALYST_PASS}@localhost:27017/binance?authSource=admin" \
    --collection=trades > "$TRADES_FILE"
  docker compose -f "$MONGO_COMPOSE_FILE" exec -T mongos \
    mongoexport --uri="mongodb://${ANALYST_USER}:${ANALYST_PASS}@localhost:27017/binance?authSource=admin" \
    --collection=book > "$BOOK_FILE"
fi

echo "Exportación completada:"
echo " - Trades: $(wc -l < "$TRADES_FILE" | tr -d ' ') registros exportados."
echo " - Book:   $(wc -l < "$BOOK_FILE" | tr -d ' ') registros exportados."

echo ""
echo "=========================================================="
echo "2/4 Creando directorios destino en HDFS..."
echo "=========================================================="
docker exec -e HADOOP_HEAPSIZE_MAX=128m "$NAMENODE_CONTAINER" hdfs dfs -mkdir -p /proyecto/trades /proyecto/book /proyecto/static

echo ""
echo "=========================================================="
echo "3/4 Transfiriendo archivos al NameNode ($NAMENODE_CONTAINER)..."
echo "=========================================================="
docker cp "$(host_path "$TRADES_FILE")" "$NAMENODE_CONTAINER":/tmp/trades.json
docker cp "$(host_path "$BOOK_FILE")" "$NAMENODE_CONTAINER":/tmp/book.json
docker cp "$(host_path "$STATIC_METADATA_FILE")" "$NAMENODE_CONTAINER":/tmp/token_metadata.csv

echo ""
echo "=========================================================="
echo "4/4 Cargando archivos a HDFS (/proyecto/trades, /book y /static)..."
echo "=========================================================="
docker exec -e HADOOP_HEAPSIZE_MAX=128m "$NAMENODE_CONTAINER" hdfs dfs -put -f /tmp/trades.json /proyecto/trades/
docker exec -e HADOOP_HEAPSIZE_MAX=128m "$NAMENODE_CONTAINER" hdfs dfs -put -f /tmp/book.json /proyecto/book/
docker exec -e HADOOP_HEAPSIZE_MAX=128m "$NAMENODE_CONTAINER" hdfs dfs -put -f /tmp/token_metadata.csv /proyecto/static/

# Limpieza temporal en el NameNode (docker cp crea archivos como root en /tmp con sticky bit)
docker exec -u 0 "$NAMENODE_CONTAINER" rm -f /tmp/trades.json /tmp/book.json /tmp/token_metadata.csv || true

echo ""
echo "Listando contenido en HDFS:"
docker exec -e HADOOP_HEAPSIZE_MAX=128m "$NAMENODE_CONTAINER" hdfs dfs -ls /proyecto/trades /proyecto/book /proyecto/static

echo ""
echo "¡Carga a HDFS finalizada con éxito!"
