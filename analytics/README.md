# Fase 6, 7 y 8: Hive, Integración de Datos y Capa Analítica

Este directorio contiene la infraestructura analítica con Apache Hive 4.0.0, la integración y carga de datos desde MongoDB hacia HDFS, el enriquecimiento con metadatos estáticos, la transformación a modelos analíticos y las consultas de detección de anomalías (*wash trading*).

---

## 1. Arquitectura de la Capa Analítica

```text
MongoDB (trades, book) + analytics/data/token_metadata.csv
         │
         ▼ (mongoexport con usuario 'analyst' + hdfs dfs -put)
HDFS (/proyecto/trades, /proyecto/book, /proyecto/static)
         │
         ▼
Hive Metastore + PostgreSQL 15 + HiveServer2 (Tez Local Mode)
         │
         ├─► raw_trades, raw_book, static_token_metadata (Tablas Externas)
         ├─► clean_trades & clean_book (Limpieza, Tipado DECIMAL, Spread)
         ├─► enriched_trades (JOIN con metadatos estáticos de tokens)
         ├─► features_1min (Agregaciones por minuto + anomaly_score 0–4)
         └─► Consultas analíticas Q1–Q7 + Gráficas (docs/charts/)
```

---

## 2. Componentes

| Archivo | Descripción |
| :--- | :--- |
| [`Dockerfile.hive`](Dockerfile.hive) | Extiende `apache/hive:4.0.0` agregando el driver JDBC oficial de PostgreSQL (`/opt/hive/lib/postgresql-42.7.4.jar`). |
| [`conf/`](conf/) | Archivos XML (`core-site.xml`, `hdfs-site.xml`, `hive-site.xml`, `tez-site.xml`) para conectar Hive a HDFS, PostgreSQL y Tez en modo local. |
| [`docker-compose.hive.yml`](docker-compose.hive.yml) | Despliegue de PostgreSQL (Hive Metastore DB), Hive Metastore y HiveServer2 con healthchecks, conectados a la red `pipeline_net`. |
| [`data/token_metadata.csv`](data/token_metadata.csv) | Dataset estático con metadatos públicos de los 5 pares (red, categoría, tier de capitalización, `tick_size`, `step_size`). |
| [`export_to_hdfs.sh`](export_to_hdfs.sh) | Exporta `trades` y `book` desde MongoDB (usuario `analyst`) y sube tanto las exportaciones como el CSV estático a HDFS. |
| [`01_create_raw_tables.sql`](01_create_raw_tables.sql) | Crea la base `binance_analytics` y las tablas externas `raw_trades`, `raw_book` y `static_token_metadata`. |
| [`02_clean_and_transform.sql`](02_clean_and_transform.sql) | Genera `clean_trades`, `clean_book`, `enriched_trades` y `features_1min` en formato columnar **Parquet (Snappy)** (incluyendo `price_change`, `avg_spread_bps` y `anomaly_score`). |
| [`03_analytical_queries.sql`](03_analytical_queries.sql) | Batería de 7 consultas analíticas complejas (Q1–Q6) y demostración de linaje de datos de extremo a extremo (Q7). |
| [`04_validate_wash_trading.sql`](04_validate_wash_trading.sql) | Validación controlada sin modificar datos reales: verifica que un minuto sintético de *wash trading* dispare `anomaly_score = 4/4` y uno orgánico `0/4`. |
| [`run_pipeline.sh`](run_pipeline.sh) | Orquestador de un solo comando: valida que Mongo, HDFS y Hive estén listos y ejecuta exportación → tablas → consultas → gráficas (acepta `--validate`). |
| [`demo_exam.sh`](demo_exam.sh) | Demo rápida en vivo para el examen (~20s): muestra consumo de RAM de los 16 nodos, HDFS, RBAC de MongoDB y consultas en vivo sobre Hive/Parquet. |
| [`verify_hive.sh`](verify_hive.sh) | Ejecuta `01_create_raw_tables.sql` y `02_clean_and_transform.sql` y valida conteos y muestras en Hive. |
| [`run_analysis.sh`](run_analysis.sh) | Ejecuta las consultas analíticas, exporta resultados CSV a `analytics/results/` y dispara la generación de gráficas y linaje. |
| [`generate_charts.py`](generate_charts.py) | Genera gráficas PNG en `docs/charts/` y la tabla comparativa `docs/data_lineage.md` a partir de los CSV exportados por Hive (requiere `matplotlib`). |

---

## 3. Instrucciones de Ejecución

### Paso 1: Iniciar los servicios de Hive
Asegúrate de que el clúster Hadoop (y la red `pipeline_net`) estén activos.
```bash
docker compose -f docker-compose.hive.yml up -d --build
```

### Paso 2 (Recomendado): Ejecutar todo el pipeline analítico en un solo comando
```bash
./run_pipeline.sh --validate
```

*(También puedes ejecutar cada etapa por separado: `./export_to_hdfs.sh`, `./verify_hive.sh` y `./run_analysis.sh`.)*

Para abrir una sesión interactiva en Beeline:
```bash
docker exec -it proyecto-hive-server2 beeline -u "jdbc:hive2://localhost:10000/binance_analytics" -n hive -p hive
```
