
# Hadoop / HDFS

Infraestructura de almacenamiento distribuido del proyecto de detección de señales de wash trading en Binance Spot.

## Arquitectura

- Apache Hadoop 3.4.3
- 1 NameNode
- 2 DataNodes
- Factor de replicación: 2
- Red Docker compartida: `pipeline_net`

## Iniciar Hadoop

Desde la raíz del repositorio:

```powershell
docker compose -f hadoop/docker-compose.yml up -d
```

## Verificar los contenedores

```powershell
docker compose -f hadoop/docker-compose.yml ps
```

## Verificar los DataNodes

```powershell
docker exec proyecto-hdfs-namenode hdfs dfsadmin -report
```

Se esperan 2 DataNodes activos.

## Crear directorios HDFS

```powershell
docker exec proyecto-hdfs-namenode hdfs dfs -mkdir -p /proyecto/trades /proyecto/book
```

## Consultar archivos en HDFS

```powershell
docker exec proyecto-hdfs-namenode hdfs dfs -ls /proyecto
```

## Integración con Hive

Endpoint HDFS interno:

`hdfs://namenode:9000`

Directorios:

- `/proyecto/trades`
- `/proyecto/book`

Los servicios externos deben conectarse a la red Docker `pipeline_net`.

Para utilizar `docker exec` o `docker cp`, el nombre del contenedor NameNode es `proyecto-hdfs-namenode`.

## Interfaz web

http://localhost:9870

## Persistencia

Los datos se almacenan en volúmenes Docker persistentes.

No ejecutar `docker compose down -v` salvo que se desee eliminar deliberadamente los datos almacenados.

## Pruebas realizadas

- NameNode funcionando.
- 2 DataNodes activos.
- Escritura y lectura verificadas.
- Replicación 2 verificada con `fsck`: HEALTHY.
- Resolución DNS de `namenode` desde `pipeline_net` verificada.

## Integración Completada (MongoDB → HDFS → Hive)

- Exportación automatizada desde `mongos` (usuario `analyst`) y carga en `/proyecto/trades`, `/proyecto/book` y `/proyecto/static` mediante `analytics/export_to_hdfs.sh`.
- Tablas externas RAW y tablas analíticas Parquet en Apache Hive 4.0.0 verificadas de extremo a extremo mediante `./analytics/run_pipeline.sh --validate`.
