# PRUEBA DE FAILOVER EN SHARD1RS (CON AUTENTICACION)
# Ejecutar desde PowerShell con Docker activo.
# El consumidor debe estar ejecutándose en otra terminal.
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

$adminUser = $values['ADMIN_USER']
$adminPass = $values['ADMIN_PASS']
$nodes = @('infrastructure-s1a-1', 'infrastructure-s1b-1', 'infrastructure-s1c-1')

# En un clúster particionado con --keyFile, los usuarios creados vía mongos viven en cfgRS.
# Si shard1RS aún no tiene el usuario local de administración para rs.status(), se registra
# una sola vez mediante localhost exception en el primario actual del shard.
$checkAuth = docker exec infrastructure-s1a-1 mongosh --quiet `
    --username $adminUser --password $adminPass --authenticationDatabase admin `
    --eval "db.runCommand({ connectionStatus: 1 }).authInfo.authenticatedUsers.length" 2>$null

if ($LASTEXITCODE -ne 0 -or "$checkAuth".Trim() -eq '0') {
    foreach ($node in $nodes) {
        docker exec $node mongosh --quiet --eval `
            "try { db.getSiblingDB('admin').createUser({ user: '$adminUser', pwd: '$adminPass', roles: ['root'] }); } catch (e) {}" 2>$null | Out-Null
    }
}

function Show-ReplicaSetStatus {
    param([string]$Container)
    docker exec $Container mongosh --quiet `
        --username $adminUser --password $adminPass --authenticationDatabase admin `
        --eval "rs.status().members.map(m => ({name:m.name, state:m.stateStr}))"
}

function Get-PrimaryContainer {
    foreach ($node in $nodes) {
        $isPrimary = docker exec $node mongosh --quiet `
            --username $adminUser --password $adminPass --authenticationDatabase admin `
            --eval "db.hello().isWritablePrimary" 2>$null
        if ("$isPrimary".Trim() -eq 'true') { return $node }
    }
    return 'infrastructure-s1a-1'
}

# 1. Estado inicial del replica set
Write-Host "=== 1. Estado inicial de shard1RS ==="
$primaryContainer = Get-PrimaryContainer
Show-ReplicaSetStatus -Container $primaryContainer

# 2. Detener el nodo PRIMARY actual
Write-Host "=== 2. Deteniendo nodo PRIMARY ($primaryContainer) ==="
docker stop $primaryContainer
Start-Sleep -Seconds 12

# 3. Consultar el nuevo PRIMARY desde un nodo sobreviviente
$survivorContainer = ($nodes | Where-Object { $_ -ne $primaryContainer } | Select-Object -First 1)
Write-Host "=== 3. Nuevo estado tras failover (consultado en $survivorContainer) ==="
Show-ReplicaSetStatus -Container $survivorContainer

# 4. Reiniciar el nodo original
Write-Host "=== 4. Reiniciando nodo original ($primaryContainer) ==="
docker start $primaryContainer
Start-Sleep -Seconds 8

# 5. Verificar la configuración final
Write-Host "=== 5. Configuración final de shard1RS ==="
Show-ReplicaSetStatus -Container $primaryContainer
