#!/usr/bin/env bash
# Run ONCE, after `docker compose up -d`, from the infrastructure/ folder.
# It links the nodes into replica sets, registers the shards and shards the collections.
set -e

echo "1/5 Initializing config server replica set..."
docker compose exec -T cfg1 mongosh --quiet --eval '
rs.initiate({_id: "cfgRS", configsvr: true, members: [
  {_id: 0, host: "cfg1:27017"},
  {_id: 1, host: "cfg2:27017"},
  {_id: 2, host: "cfg3:27017"}
]})'

echo "2/5 Initializing shard 1 replica set..."
docker compose exec -T s1a mongosh --quiet --eval '
rs.initiate({_id: "shard1RS", members: [
  {_id: 0, host: "s1a:27017"},
  {_id: 1, host: "s1b:27017"},
  {_id: 2, host: "s1c:27017"}
]})'

echo "3/5 Initializing shard 2 replica set..."
docker compose exec -T s2a mongosh --quiet --eval '
rs.initiate({_id: "shard2RS", members: [
  {_id: 0, host: "s2a:27017"},
  {_id: 1, host: "s2b:27017"},
  {_id: 2, host: "s2c:27017"}
]})'

echo "4/5 Waiting 30s for each replica set to elect a primary..."
sleep 30

echo "5/5 Registering shards and sharding the collections..."
docker compose exec -T mongos mongosh --quiet --eval '
sh.addShard("shard1RS/s1a:27017,s1b:27017,s1c:27017");
sh.addShard("shard2RS/s2a:27017,s2b:27017,s2c:27017");
sh.enableSharding("binance");
sh.shardCollection("binance.trades", {s: 1, T: 1});
sh.shardCollection("binance.book", {s: 1, ingested_at: 1});
sh.status();'

echo "Done! Connect to mongodb://localhost:27017"
