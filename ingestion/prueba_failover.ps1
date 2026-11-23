
# PRUEBA DE FAILOVER
# Ejecutar desde PowerShell con Docker activo.
# El consumidor debe estar ejecutándose en otra terminal.

# 1. Estado inicial del replica set
docker exec infrastructure-s1a-1 mongosh --quiet --eval "rs.status().members.map(m => ({name:m.name, state:m.stateStr}))"

# 2. Detener el nodo PRIMARY
docker stop infrastructure-s1a-1

# 3. Consultar el nuevo PRIMARY
docker exec infrastructure-s1b-1 mongosh --quiet --eval "rs.status().members.map(m => ({name:m.name, state:m.stateStr}))"

# 4. Reiniciar el nodo original
docker start infrastructure-s1a-1

# 5. Verificar la configuración final
docker exec infrastructure-s1a-1 mongosh --quiet --eval "rs.status().members.map(m => ({name:m.name, state:m.stateStr}))"
