# Estado del Proyecto y Guía de Contexto Compartido (Equipo + Asistentes IA)

> **Propósito de este archivo:** Resumir en un solo lugar la arquitectura real del repositorio, los contratos técnicos entre capas, lo que ya está completo y lo que falta por hacer. Cualquier integrante del equipo (o su agente de IA) puede leer **este archivo primero** para trabajar sin romper convenciones ni gastar contexto leyendo todo el repositorio.

---

## 1. Resumen Ejecutivo

- **Materia:** Bases de Datos No Relacionales (Otoño 2026)
- **Caso de uso:** Detección probabilística de señales de *wash trading* y evaluación de calidad de volumen en tiempo real sobre 5 pares de Binance Spot (`BTCUSDT`, `ETHUSDT`, `BNBUSDT`, `SOLUSDT`, `XRPUSDT`).
- **Streams:** `aggTrade` (colección `binance.trades`) + `bookTicker` (colección `binance.book`).
- **Stack:**
  - **Ingesta NoSQL (CP):** MongoDB 7 sharded cluster (3 config servers `cfgRS` + 2 shards de 3 nodos `shard1RS`/`shard2RS` + router `mongos`), `w: "majority"`, RBAC + keyfile.
  - **Almacenamiento distribuido:** Apache Hadoop 3.4.3 HDFS (1 NameNode + 2 DataNodes, factor de replicación 2).
  - **Motor OLAP / Analítica:** Apache Hive 4.0.0 + PostgreSQL 15 Metastore + HiveServer2 (Tez en modo local sobre HDFS, sin YARN).

---

## 2. Contratos Técnicos Acordados (NO cambiar sin avisar al equipo)

| Componente | Contrato exacto | Ubicación |
| :--- | :--- | :--- |
| Red Docker compartida | `pipeline_net` (creada por `hadoop/docker-compose.yml`, usada como `external: true` en Hive) | `hadoop/docker-compose.yml`, `analytics/docker-compose.hive.yml` |
| Contenedor NameNode | `proyecto-hdfs-namenode` (hostname/alias en red: `namenode`, RPC: `hdfs://namenode:9000`, Web UI: `http://localhost:9870`) | `hadoop/docker-compose.yml` |
| Rutas en HDFS | `/proyecto/trades`, `/proyecto/book`, `/proyecto/static` | `analytics/export_to_hdfs.sh`, `analytics/01_create_raw_tables.sql` |
| MongoDB router & DB | `localhost:27017`, base `binance`, colecciones `trades` (shard key única `{s:1, a:1}` + índice `{s:1, T:-1}`) y `book` (`{s:1, ingested_at:1}`) | `infrastructure/init-cluster.sh` |
| Usuarios MongoDB (`.env`) | `ADMIN_USER` (`root`), `INGEST_USER` (`insertOnly`), `ANALYST_USER` (`read` sobre `binance`) | `.env.example`, `infrastructure/init-cluster.sh` |
| Servicios Hive | `hive-metastore-db` (Postgres 15), `hive-metastore` (`:9083`), `hive-server2` (`:10000` JDBC / `:10002` UI) | `analytics/docker-compose.hive.yml` |
| Base de datos Hive | `binance_analytics` (`raw_trades`, `raw_book`, `static_token_metadata`, `clean_trades`, `clean_book`, `enriched_trades`, `features_1min`) | `analytics/01_create_raw_tables.sql`, `analytics/02_clean_and_transform.sql` |

---

## 3. Mapa del Checklist: Qué Está Hecho vs. Qué Falta

### Completado en código y/o documentación ✅
- **Fase 0–4 (Setup, Stream, MongoDB Sharded + RBAC + CAP):**
  - `infrastructure/docker-compose.yml`, `infrastructure/init-cluster.sh`, `infrastructure/test-access.sh`.
  - Documentación completa en `README.md` (diccionario, variables, ética, arquitectura, topología, CAP = CP, RBAC).
- **Fase 5 (Ingesta productiva + pruebas):**
  - `ingestion/consumer.py` (reconección, batches de 100 / 1s, manejo de duplicados `BulkWriteError` 11000, métricas CSV).
  - `ingestion/prueba_continuidad.ps1`, `ingestion/prueba_failover.ps1`.
  - Evidencias en `README.md` (`.explain("executionStats")` con índice `s_1_T_-1`, prueba de carga de 833,419 eventos sin pérdidas, prueba de failover).
- **Fase 6 (Hadoop HDFS + Hive e integración):**
  - `hadoop/` (NameNode + 2 DataNodes, replicación 2, probado `HEALTHY`).
  - `analytics/Dockerfile.hive` (agrega driver JDBC PostgreSQL a `apache/hive:4.0.0`), `analytics/conf/*.xml` (HDFS, Postgres, Tez local), `analytics/docker-compose.hive.yml`.
  - `analytics/export_to_hdfs.sh` (exporta desde `mongos` como `analyst` y carga `trades`, `book` y `token_metadata.csv` a HDFS).
- **Fase 7 (Limpieza, enriquecimiento y transformación en Hive — código listo):**
  - `analytics/data/token_metadata.csv` (dataset estático de los 5 tokens).
  - `analytics/01_create_raw_tables.sql` (`raw_trades`, `raw_book`, `static_token_metadata`).
  - `analytics/02_clean_and_transform.sql` (`clean_trades`, `clean_book`, `enriched_trades`, `features_1min` con `price_change`, `avg_spread_bps`, `spread_change` y `anomaly_score` 0–4).
  - `analytics/verify_hive.sh`.
- **Fase 8 (Consultas analíticas y script de gráficas — código listo):**
  - `analytics/03_analytical_queries.sql` (Q1–Q6 consultas complejas + Q7 demo de linaje de 4 capas).
  - `analytics/run_analysis.sh` y `analytics/generate_charts.py` (exporta CSVs a `analytics/results/` y genera PNGs en `docs/charts/`).

### Pendiente por ejecutar / cerrar ❌
1. **Ejecución real end-to-end con Docker Desktop encendido:**
   - Capturar datos con `python ingestion/consumer.py` (idealmente varias horas para obtener resultados ricos).
   - Levantar Hadoop + Hive (`docker compose -f hadoop/docker-compose.yml up -d` y `docker compose -f analytics/docker-compose.hive.yml up -d --build`).
   - Correr `./analytics/export_to_hdfs.sh`, `./analytics/verify_hive.sh` y `./analytics/run_analysis.sh`.
   - Verificar que se generen las gráficas reales en `docs/charts/` y guardar la salida real de `Q7` (linaje de un evento).
2. **Gráfica de prueba de carga (Ingesta) y medición de `explore_stream.py`:**
   - Reemplazar el placeholder `[N] eventos en 60 segundos ([X] eventos/segundo)` en `README.md` (línea ~274) con el resultado real de `python ingestion/explore_stream.py`.
   - Opcional: generar gráfica de la prueba de carga (recibidos vs. guardados) en `docs/charts/`.
3. **Cierre del `README.md` (Fase 9 — Polish):**
   - *(Ya hecha la Tabla de Contenidos y actualizada la sección de Hive en `README.md`.)*
   - Completar la sección **"Cómo Ejecutar el Proyecto"** agregando los pasos de Hadoop, Hive, exportación y ejecución de análisis (actualmente solo llega hasta `consumer.py`).
   - Agregar la sección de **Resultados, Hallazgos, Gráficas y Linaje de Datos** con los números reales obtenidos tras correr `./analytics/run_analysis.sh`.
   - Corregir el typo suelto `ura` en `README.md` (~línea 220) debajo del diagrama Mermaid.
4. **Presentación final (30% de la calificación):**
   - Grabar video corto (o preparar demo en vivo) del failover de MongoDB.
   - Armar la historia: evento crudo → pipeline distribuido → hallazgos (*"¿es real este volumen?"*).
   - Ensayar y asegurar que todos los integrantes puedan responder preguntas de arquitectura y Teorema CAP.

---

## 4. Orden Exacto de Ejecución End-to-End

```bash
# 1. MongoDB sharded cluster (desde la raíz)
cd infrastructure && docker compose up -d && ./init-cluster.sh && cd ..

# 2. Capturar datos reales de Binance (dejar correr varios minutos/horas)
python ingestion/consumer.py

# 3. Hadoop HDFS (crea red pipeline_net)
docker compose -f hadoop/docker-compose.yml up -d

# 4. Apache Hive + Postgres Metastore
docker compose -f analytics/docker-compose.hive.yml up -d --build

# 5. Exportar MongoDB -> HDFS (incluye dataset estático)
./analytics/export_to_hdfs.sh

# 6. Crear tablas RAW, limpiar, enriquecer y transformar
./analytics/verify_hive.sh

# 7. Ejecutar las 7 consultas analíticas y generar gráficas en docs/charts/
./analytics/run_analysis.sh
```

---

## 5. Reglas de Colaboración para Agentes IA y Compañeros

- **No editar la carpeta de otro compañero** sin coordinar (`infrastructure/`, `ingestion/`, `hadoop/`, `analytics/`).
- **No inventar resultados numéricos ni gráficas sintéticas** en el `README.md`: primero correr el pipeline con Docker y usar salidas reales de `analytics/results/`.
- **No subir archivos pesados** (`.env`, `mongo-keyfile`, `analytics/data_export/`, `analytics/results/`, `ingestion/metrics/` ya están en `.gitignore`).
