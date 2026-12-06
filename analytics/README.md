# Fase 6: Hive e Integración de Datos (Estudiante 3)

Este directorio contiene la infraestructura analítica con Apache Hive, la integración y carga de datos desde MongoDB hacia HDFS, y la creación de modelos analíticos (tablas RAW, limpieza y detección de anomalías de mercado).

---

## 1. Arquitectura de la Fase 6

```text
MongoDB (trades, book)
         │
         ▼ (mongoexport con usuario 'analyst')
Archivos JSON Lines temporales
         │
         ▼ (hdfs dfs -put)
HDFS (/proyecto/trades, /proyecto/book)
         │
         ▼
Hive Metastore + PostgreSQL
         │
         ├─► raw_trades & raw_book (Tablas Externas)
         ├─► clean_trades & clean_book (Limpieza y Tipado)
         └─► features_1min (Agregaciones y Detección de Wash Trading / Anomaly Score)
```

---

## 2. Componentes

| Archivo | Descripción |
| :--- | :--- |
| [`Dockerfile.hive`](Dockerfile.hive) | Extiende `apache/hive:4.0.0` agregando el driver JDBC oficial de PostgreSQL (`/opt/hive/lib/postgresql-42.7.4.jar`). |
| [`conf/`](conf/) | Archivos XML de configuración (`core-site.xml`, `hdfs-site.xml`, `hive-site.xml`, `tez-site.xml`) para conectar Hive a HDFS, PostgreSQL y Tez en modo local. |
| [`docker-compose.hive.yml`](docker-compose.hive.yml) | Despliegue de PostgreSQL (Hive Metastore DB), Hive Metastore y HiveServer2 con healthchecks, conectados a la red `pipeline_net`. |
| [`export_to_hdfs.sh`](export_to_hdfs.sh) | Automatiza la exportación de las colecciones desde MongoDB con credenciales de `analyst` y las sube a HDFS. |
| [`01_create_raw_tables.sql`](01_create_raw_tables.sql) | Crea la base de datos `binance_analytics` y las tablas externas `raw_trades` y `raw_book` sobre las rutas de HDFS. |
| [`02_clean_and_transform.sql`](02_clean_and_transform.sql) | Procesa y limpia los datos (`clean_trades`, `clean_book`) y genera la tabla de características `features_1min` con el cálculo de `anomaly_score`. |
| [`verify_hive.sh`](verify_hive.sh) | Script de prueba para validar que Hive puede consultar los datos y ejecutar las consultas de comprobación. |

---

## 3. Instrucciones de Ejecución

### Paso 1: Iniciar los servicios de Hive
Asegúrate de que la red `pipeline_net` exista y que el clúster Hadoop (NameNode) esté activo.
```bash
docker compose -f docker-compose.hive.yml up -d --build
```

### Paso 2: Exportar desde MongoDB y subir a HDFS
```bash
./export_to_hdfs.sh
```

### Paso 3: Crear tablas y verificar consultas en Hive
```bash
./verify_hive.sh
```
O conectarse interactivamente vía Beeline:
```bash
docker exec -it hive-server2 beeline -u "jdbc:hive2://localhost:10000/binance_analytics" -n hive -p hive
```
