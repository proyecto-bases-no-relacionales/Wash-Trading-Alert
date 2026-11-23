# Verificacion de continuidad de IDs aggTrade en los cinco simbolos.
# Ejecutar desde la raiz del repositorio, con Docker Compose iniciado.
# Requiere ADMIN_USER y ADMIN_PASS en .env.
$ErrorActionPreference = 'Stop'

$root = Split-Path -Parent $PSScriptRoot
$envFile = Join-Path $root '.env'
if (-not (Test-Path $envFile)) { throw "No se encontro .env en $root" }

$values = @{}
Get-Content $envFile | ForEach-Object {
    if ($_ -match '^\s*(ADMIN_USER|ADMIN_PASS)\s*=\s*(.*)\s*$') {
        $v = $Matches[2].Trim().Trim('"').Trim("'")
        $values[$Matches[1]] = $v
    }
}
if (-not $values['ADMIN_USER'] -or -not $values['ADMIN_PASS']) {
    throw 'Faltan ADMIN_USER o ADMIN_PASS en .env'
}

# Pasar la consulta por stdin evita crear archivos JS adicionales.
$js = @'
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
'@

Push-Location (Join-Path $root 'infrastructure')
try {
    $env:MONGODB_USER = $values['ADMIN_USER']
    $env:MONGODB_PASSWORD = $values['ADMIN_PASS']
    $js | docker compose exec -T mongos `
        mongosh --quiet --username $env:MONGODB_USER --password $env:MONGODB_PASSWORD `
        --authenticationDatabase admin --file /dev/stdin
    if ($LASTEXITCODE -ne 0) { throw "mongosh termino con codigo $LASTEXITCODE" }
}
finally {
    Remove-Item Env:MONGODB_USER -ErrorAction SilentlyContinue
    Remove-Item Env:MONGODB_PASSWORD -ErrorAction SilentlyContinue
    Pop-Location
}