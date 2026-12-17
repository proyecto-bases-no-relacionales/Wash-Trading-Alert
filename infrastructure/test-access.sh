#!/usr/bin/env bash
# Demo for the README: shows each user can only do what its role allows.
# Run from infrastructure/ after init-cluster.sh and after the consumer saved some data.
# Git Bash (Windows) convierte rutas como /tmp/x en C:/.../tmp/x al pasarlas a docker;
# esto lo desactiva. No tiene efecto en macOS/Linux.
export MSYS_NO_PATHCONV=1
source ../.env
AS() { docker compose exec -T mongos mongosh --quiet -u "$1" -p "$2" --authenticationDatabase admin binance --eval "$3"; }

echo "=== 1. analyst READS trades (should WORK) ==="
AS "$ANALYST_USER" "$ANALYST_PASS" 'printjson(db.trades.findOne())'

echo "=== 2. analyst tries to INSERT (should FAIL: not authorized) ==="
AS "$ANALYST_USER" "$ANALYST_PASS" 'db.trades.insertOne({hack: true})' || true

echo "=== 3. ingestor tries to READ (should FAIL: not authorized) ==="
AS "$INGEST_USER" "$INGEST_PASS" 'db.trades.findOne()' || true

echo "=== 4. no password at all (should FAIL: requires authentication) ==="
docker compose exec -T mongos mongosh --quiet binance --eval 'db.trades.findOne()' || true
