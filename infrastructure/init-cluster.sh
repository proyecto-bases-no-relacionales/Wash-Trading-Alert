#!/usr/bin/env bash
# Run ONCE, right after `docker compose up -d` (it waits for the nodes to be ready).
# Links the nodes into replica sets, creates the users, registers the shards
# and shards the collections.
set -e
# Git Bash (Windows) convierte rutas como /tmp/x en C:/.../tmp/x al pasarlas a docker;
# esto lo desactiva. No tiene efecto en macOS/Linux.
export MSYS_NO_PATHCONV=1

# Works from any folder: always run relative to infrastructure/
cd "$(dirname "${BASH_SOURCE[0]}")"

# Passwords come from ../.env (never commit that file). Strip Windows CRLF line endings.
# eval, not `source <(...)`: macOS ships bash 3.2, where sourcing a process substitution loads nothing.
eval "$(tr -d '\r' < ../.env)"

# `docker compose up -d` returns as soon as the containers start, before mongod
# accepts connections. These helpers poll instead of assuming a fixed delay.
# `ping` and `hello` are allowed without authentication, even with --keyFile.
WAIT_TIMEOUT=${WAIT_TIMEOUT:-120}

wait_for_ping() {
  local svc="$1" waited=0
  printf "   waiting for %s to accept connections" "$svc"
  until [ "$(docker compose exec -T "$svc" mongosh --quiet --eval 'db.adminCommand({ping: 1}).ok' 2>/dev/null | tr -d '[:space:]')" = "1" ]; do
    if [ "$waited" -ge "$WAIT_TIMEOUT" ]; then
      echo; echo "ERROR: $svc not reachable after ${WAIT_TIMEOUT}s. Check 'docker compose ps' and 'docker compose logs $svc'." >&2
      exit 1
    fi
    printf "."; sleep 2; waited=$((waited + 2))
  done
  echo " ok"
}

wait_for_primary() {
  local svc="$1" rs="$2" waited=0
  printf "   waiting for %s to elect a primary" "$rs"
  until [ -n "$(docker compose exec -T "$svc" mongosh --quiet --eval 'db.hello().primary || ""' 2>/dev/null | tr -d '[:space:]')" ]; do
    if [ "$waited" -ge "$WAIT_TIMEOUT" ]; then
      echo; echo "ERROR: $rs has no primary after ${WAIT_TIMEOUT}s." >&2
      exit 1
    fi
    printf "."; sleep 2; waited=$((waited + 2))
  done
  echo " ok"
}

echo "0/6 Waiting for every mongod to be ready..."
for svc in cfg1 cfg2 cfg3 s1a s1b s1c s2a s2b s2c; do
  wait_for_ping "$svc"
done

echo "1/6 Initializing config server replica set..."
docker compose exec -T cfg1 mongosh --quiet --eval '
rs.initiate({_id: "cfgRS", configsvr: true, members: [
  {_id: 0, host: "cfg1:27017"},
  {_id: 1, host: "cfg2:27017"},
  {_id: 2, host: "cfg3:27017"}
]})'

echo "2/6 Initializing shard 1 replica set..."
docker compose exec -T s1a mongosh --quiet --eval '
rs.initiate({_id: "shard1RS", members: [
  {_id: 0, host: "s1a:27017"},
  {_id: 1, host: "s1b:27017"},
  {_id: 2, host: "s1c:27017"}
]})'

echo "3/6 Initializing shard 2 replica set..."
docker compose exec -T s2a mongosh --quiet --eval '
rs.initiate({_id: "shard2RS", members: [
  {_id: 0, host: "s2a:27017"},
  {_id: 1, host: "s2b:27017"},
  {_id: 2, host: "s2c:27017"}
]})'

echo "4/6 Waiting for each replica set to elect a primary and for mongos..."
wait_for_primary cfg1 cfgRS
wait_for_primary s1a shard1RS
wait_for_primary s2a shard2RS
wait_for_ping mongos

echo "5/6 Creating the admin user (first user, via localhost exception)..."
docker compose exec -T mongos mongosh --quiet --eval "
db.getSiblingDB('admin').createUser({
  user: '$ADMIN_USER', pwd: '$ADMIN_PASS', roles: ['root']
})"

ADMIN="docker compose exec -T mongos mongosh --quiet -u $ADMIN_USER -p $ADMIN_PASS --authenticationDatabase admin"

echo "6/6 Registering shards, sharding collections and creating app users..."
$ADMIN --eval "
sh.addShard('shard1RS/s1a:27017,s1b:27017,s1c:27017');
sh.addShard('shard2RS/s2a:27017,s2b:27017,s2c:27017');
sh.enableSharding('binance');
// unique=true: the shard key index {s, a} is created as UNIQUE,
// so the same trade (same symbol + aggregate trade id) can never be stored twice
sh.shardCollection('binance.trades', { s: 1, a: 1 }, true);
sh.shardCollection('binance.book', {s: 1, ingested_at: 1});

const binance = db.getSiblingDB('binance');

// Índice para consultar los trades más recientes
binance.trades.createIndex(
    { s: 1, T: -1 }
);

const admin = db.getSiblingDB('admin');

// ingestor: can ONLY insert into the binance database (write-only)
admin.createRole({
  role: 'insertOnly',
  privileges: [{ resource: { db: 'binance', collection: '' }, actions: ['insert'] }],
  roles: []
});
admin.createUser({ user: '$INGEST_USER', pwd: '$INGEST_PASS', roles: ['insertOnly'] });

// analyst: can ONLY read the binance database (read-only)
admin.createUser({ user: '$ANALYST_USER', pwd: '$ANALYST_PASS', roles: [{ role: 'read', db: 'binance' }] });

sh.status();"

echo "Done! Users: $ADMIN_USER (root), $INGEST_USER (insert only), $ANALYST_USER (read only)"
