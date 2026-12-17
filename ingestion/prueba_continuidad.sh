#!/usr/bin/env bash
# Verificacion de continuidad de IDs aggTrade en los cinco simbolos.
# Version para macOS/Linux de prueba_continuidad.ps1.
# Ejecutar desde cualquier carpeta, con el cluster de infrastructure/ iniciado.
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

# La consulta se pasa por stdin para no crear archivos JS adicionales.
cd "$ROOT/infrastructure"
docker compose exec -T mongos \
  mongosh --quiet --username "$ADMIN_USER" --password "$ADMIN_PASS" \
  --authenticationDatabase admin --file /dev/stdin <<'JS'
const binance = db.getSiblingDB('binance');
const symbols = ['BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'SOLUSDT', 'XRPUSDT'];
const result = binance.trades.aggregate([
  { $match: { s: { $in: symbols } } },
  {
    $setWindowFields: {
      partitionBy: '$s',
      sortBy: { a: 1 },
      output: {
        previousId: { $shift: { output: '$a', by: -1 } }
      }
    }
  },
  { $addFields: { missingIds: { $subtract: [ { $subtract: ['$a', '$previousId'] }, 1 ] } } },
  { $match: { previousId: { $ne: null }, missingIds: { $gt: 0 } } },
  { $project: { _id: 0, s: 1, previousId: 1, a: 1, missingIds: 1, T: 1, ingested_at: 1 } },
  { $sort: { s: 1, a: 1 } }
], { allowDiskUse: true }).toArray();
print('Discontinuidades encontradas: ' + result.length);
result.forEach(x => print(EJSON.stringify(x)));
JS
