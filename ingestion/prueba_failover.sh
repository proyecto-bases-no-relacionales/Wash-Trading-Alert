#!/usr/bin/env bash
# PRUEBA DE FAILOVER EN SHARD1RS (CON AUTENTICACION)
# Version para macOS/Linux de prueba_failover.ps1.
# Ejecutar con Docker activo y el consumidor corriendo en otra terminal.
# Requiere ADMIN_USER y ADMIN_PASS en .env.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="$ROOT/.env"
[ -f "$ENV_FILE" ] || { echo "No se encontro .env en $ROOT" >&2; exit 1; }

# Lee una variable de .env sin ejecutar el archivo (quita comillas y espacios).
env_value() {
  sed -nE "s/^[[:space:]]*$1[[:space:]]*=[[:space:]]*(.*)$/\1/p" "$ENV_FILE" \
    | tail -1 | sed -E "s/[[:space:]]+$//; s/^[\"'](.*)[\"']$/\1/"
}
ADMIN_USER="$(env_value ADMIN_USER)"
ADMIN_PASS="$(env_value ADMIN_PASS)"
if [ -z "$ADMIN_USER" ] || [ -z "$ADMIN_PASS" ]; then
  echo "Faltan ADMIN_USER o ADMIN_PASS en .env" >&2
  exit 1
fi

NODES=(infrastructure-s1a-1 infrastructure-s1b-1 infrastructure-s1c-1)

mongo_auth() {
  local container="$1"; shift
  docker exec "$container" mongosh --quiet \
    --username "$ADMIN_USER" --password "$ADMIN_PASS" --authenticationDatabase admin "$@"
}

# En un cluster particionado con --keyFile, los usuarios creados via mongos viven en cfgRS.
# Si shard1RS aun no tiene el usuario local de administracion para rs.status(), se registra
# una sola vez mediante localhost exception en cada nodo del shard.
auth_count="$(mongo_auth infrastructure-s1a-1 \
  --eval "db.runCommand({ connectionStatus: 1 }).authInfo.authenticatedUsers.length" 2>/dev/null || echo 0)"
if [ "$(echo "$auth_count" | tr -d '[:space:]')" = "0" ]; then
  for node in "${NODES[@]}"; do
    docker exec "$node" mongosh --quiet --eval \
      "try { db.getSiblingDB('admin').createUser({ user: '$ADMIN_USER', pwd: '$ADMIN_PASS', roles: ['root'] }); } catch (e) {}" \
      >/dev/null 2>&1 || true
  done
fi

show_status() {
  mongo_auth "$1" --eval "rs.status().members.map(m => ({name:m.name, state:m.stateStr}))"
}

primary_container() {
  for node in "${NODES[@]}"; do
    is_primary="$(mongo_auth "$node" --eval "db.hello().isWritablePrimary" 2>/dev/null || true)"
    if [ "$(echo "$is_primary" | tr -d '[:space:]')" = "true" ]; then
      echo "$node"; return
    fi
  done
  echo infrastructure-s1a-1
}

# 1. Estado inicial del replica set
echo "=== 1. Estado inicial de shard1RS ==="
PRIMARY="$(primary_container)"
show_status "$PRIMARY"

# 2. Detener el nodo PRIMARY actual
echo "=== 2. Deteniendo nodo PRIMARY ($PRIMARY) ==="
docker stop "$PRIMARY"
sleep 12

# 3. Consultar el nuevo PRIMARY desde un nodo sobreviviente
for node in "${NODES[@]}"; do
  if [ "$node" != "$PRIMARY" ]; then SURVIVOR="$node"; break; fi
done
echo "=== 3. Nuevo estado tras failover (consultado en $SURVIVOR) ==="
show_status "$SURVIVOR"

# 4. Reiniciar el nodo original
echo "=== 4. Reiniciando nodo original ($PRIMARY) ==="
docker start "$PRIMARY"
sleep 8

# 5. Verificar la configuracion final
echo "=== 5. Configuracion final de shard1RS ==="
show_status "$PRIMARY"
