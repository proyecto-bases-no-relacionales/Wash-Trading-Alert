#!/usr/bin/env bash
# Run ONCE, after `docker compose up -d`, from the infrastructure/ folder.
# Links the nodes into replica sets, creates the users, registers the shards
# and shards the collections.
set -e

# Passwords come from ../.env (never commit that file)
source ../.env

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

echo "4/6 Waiting 30s for each replica set to elect a primary..."
sleep 30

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
