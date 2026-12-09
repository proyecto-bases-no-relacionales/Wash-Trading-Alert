# Estado del Proyecto y Guía de Contexto Compartido (Equipo + Asistentes IA)

> **Propósito de este archivo:** Resumir en un solo lugar la arquitectura real del repositorio, los contratos técnicos entre capas, el estado frente a la rúbrica oficial del curso (`COM-22102-001`) y lo que falta por hacer. Cualquier integrante del equipo (o su agente de IA) puede leer **este archivo primero** para trabajar sin romper convenciones ni gastar contexto leyendo todo el repositorio.

---

## 1. Resumen Ejecutivo

- **Materia:** Bases de Datos No Relacionales (`COM-22102-001`, Otoño 2026)
- **Evaluación oficial:** Repositorio funcional **40%** · Escrito (`README.md`) **30%** · Presentación final **30%**
- **Caso de uso:** Detección probabilística de señales de *wash trading* y evaluación de calidad de volumen en tiempo real sobre 5 pares de Binance Spot (`BTCUSDT`, `ETHUSDT`, `BNBUSDT`, `SOLUSDT`, `XRPUSDT`).
- **Streams:** `aggTrade` (colección `binance.trades`) + `bookTicker` (colección `binance.book`), 14 atributos útiles (>10), caudal medido ~446.3 eventos/s (>1 evento/s).
- **Stack:**
  - **Ingesta NoSQL (CP):** MongoDB 7 sharded cluster (3 config servers `cfgRS` + 2 shards de 3 nodos `shard1RS`/`shard2RS` + router `mongos`), `w: "majority"`, RBAC + keyfile.
  - **Almacenamiento distribuido:** Apache Hadoop 3.4.3 HDFS (1 NameNode + 2 DataNodes, factor de replicación 2).
  - **Motor OLAP / Analítica:** Apache Hive 4.0.0 + PostgreSQL 15 Metastore + HiveServer2 (Tez en modo local sobre HDFS, sin YARN), arquitectura Medallion (`TEXTFILE` en Bronze RAW → `PARQUET (SNAPPY)` en Silver/Gold).

---

## 2. Contratos Técnicos Acordados (NO cambiar sin avisar al equipo)

| Componente | Contrato exacto | Ubicación |
| :--- | :--- | :--- |
| Red Docker compartida | `pipeline_net` (creada por `hadoop/docker-compose.yml`, usada como `external: true` en Hive) | `hadoop/docker-compose.yml`, `analytics/docker-compose.hive.yml` |
| Contenedor NameNode | `proyecto-hdfs-namenode` (hostname/alias en red: `namenode`, RPC: `hdfs://namenode:9000`, Web UI: `http://localhost:9870`) | `hadoop/docker-compose.yml` |
| Rutas en HDFS | `/proyecto/trades`, `/proyecto/book`, `/proyecto/static` | `analytics/export_to_hdfs.sh`, `analytics/01_create_raw_tables.sql` |
| MongoDB router & DB | `localhost:27017`, base `binance`, colecciones `trades` (shard key única `{s:1, a:1}` + índice `{s:1, T:-1}`) y `book` (`{s:1, ingested_at:1}`) | `infrastructure/init-cluster.sh` |
| Usuarios MongoDB (`.env`) | `ADMIN_USER` (`root`), `INGEST_USER` (`insertOnly`), `ANALYST_USER` (`read` sobre `binance`) | `.env.example`, `infrastructure/init-cluster.sh` |
| Servicios Hive | `proyecto-hive-metastore-db` (Postgres 15), `proyecto-hive-metastore` (`:9083`), `proyecto-hive-server2` (`:10000` JDBC / `:10002` UI), imagen construida con `Dockerfile.hive` (agrega `postgresql-42.7.4.jar`) | `analytics/Dockerfile.hive`, `analytics/docker-compose.hive.yml`, `analytics/conf/*.xml` |
| Base de datos Hive | `binance_analytics`: RAW (`raw_trades`, `raw_book`, `static_token_metadata` en `TEXTFILE`) → Analíticas (`clean_trades`, `clean_book`, `enriched_trades`, `features_1min` en `PARQUET SNAPPY`) | `analytics/01_create_raw_tables.sql`, `analytics/02_clean_and_transform.sql` |

---

## 3. Cumplimiento Frente a la Rúbrica Oficial

| Etapa de la Rúbrica | Estado | Evidencia en el repositorio | Pendiente para 10/10 |
| :--- | :---: | :--- | :--- |
| **1. Selección del stream** (datos reales, ≥10 atributos, ≥1 ev/s, org/repo, diccionario, variables, ética) | ✅ 98% | `README.md`, `ingestion/explore_stream.py` | Reemplazar placeholder `[N]`/`[X]` de `explore_stream.py` en `README.md` (~línea 287). |
| **2. Infraestructura y Configuración** (NoSQL con replicación+sharding, OLAP, RBAC, diagramas, CAP) | ✅ 100% | `infrastructure/`, `hadoop/`, `analytics/docker-compose.hive.yml`, `analytics/Dockerfile.hive`, `analytics/conf/*.xml`, `README.md` (CP + diagramas) | Ninguno en diseño; validar arranque integral en Docker. |
| **3. Capa de Ingesta** (consumidor directo, verdad operativa baja latencia, pruebas de carga sin pérdida, resiliencia/failover) | ✅ 95% | `ingestion/consumer.py`, `prueba_continuidad.ps1`, `prueba_failover.ps1`, `.explain("executionStats")` y pruebas reales (833,419 eventos + failover) en `README.md` | Grabar video/demo del failover para la presentación (opcional: gráfica de carga). |
| **4. Procesamiento Analítico** (limpieza, enriquecimiento con dataset estático, transformación a modelo analítico, pruebas y docs) | ✅ 100% verificado en vivo | `analytics/data/token_metadata.csv`, `01_create_raw_tables.sql`, `02_clean_and_transform.sql` (`PARQUET SNAPPY`), `04_validate_wash_trading.sql` (`PASS 4/4` y `0/4`), `run_pipeline.sh`, `analytics/README.md` | Completo y probado end-to-end en Docker. |
| **5. Análisis de Resultados** (≥5 consultas complejas ejecutadas, trazabilidad/linaje comparativo, hallazgos técnicos + impacto de negocio en `README.md`, gráficas) | ✅ 100% verificado en vivo | `analytics/03_analytical_queries.sql` (Q1–Q7 ejecutadas sobre 4,647 trades + 53,989 book), `docs/charts/*.png`, `docs/data_lineage.md`, sección de hallazgos + linaje en `README.md` | Completo (opcional: capturar una ventana más larga de varias horas para enriquecer `hourly_anomaly_trend.png`). |

---

## 4. Mejoras y Upgrades Ya Integrados en `analytics/`

- **Driver JDBC PostgreSQL + XML reales:** `analytics/Dockerfile.hive` empaqueta `postgresql-42.7.4.jar` y `analytics/conf/` monta `core-site.xml`, `hdfs-site.xml`, `hive-site.xml` y `tez-site.xml` (Tez en modo local sobre HDFS) con *healthchecks* en Compose.
- **Formato columnar Parquet (Snappy):** `clean_trades`, `clean_book`, `enriched_trades` y `features_1min` se almacenan con `STORED AS PARQUET` (patrón Medallion Bronze → Silver → Gold).
- **Orquestador de un solo comando:** `analytics/run_pipeline.sh` verifica Docker, `mongos`, `proyecto-hdfs-namenode` y espera a que `hive-server2:10000` responda antes de correr `export_to_hdfs.sh` → `verify_hive.sh` → `run_analysis.sh`.
- **Validación sintética de *wash trading*:** `analytics/04_validate_wash_trading.sql` (activable con `--validate`) prueba en modo solo lectura un minuto sintético de *wash trading* (esperado `4/4`) vs. actividad orgánica (esperado `0/4`) sin contaminar datos reales.
- **Linaje y gráficas automáticas:** `analytics/generate_charts.py` produce 3 gráficas PNG en `docs/charts/` y genera automáticamente la tabla comparativa de 4 capas en `docs/data_lineage.md`.
- **Gobernanza de memoria y velocidad (apto para 1 laptop de ~4 GB RAM en Docker):** `--wiredTigerCacheSizeGB 0.25` + `mem_limit` en los 10 nodos MongoDB, `-Xmx256m` + `G1GC` en Hadoop HDFS, `-Xmx384m`/`-Xmx640m` + `hive.server2.tez.initialize.default.sessions=false` en Hive, eliminación de consultas duplicadas en `run_analysis.sh` y script rápido `./analytics/demo_exam.sh` para demostración en vivo.

---

## 5. Pendientes Exactos para Cerrar la Entrega Final

1. **Ejecución real end-to-end (requiere Docker Desktop encendido):**
   - Capturar datos con `python ingestion/consumer.py` (idealmente varias horas para obtener resultados ricos).
   - Levantar Hadoop + Hive y ejecutar `./analytics/run_pipeline.sh --validate`.
   - Verificar salidas reales en `analytics/results/`, gráficas en `docs/charts/` y linaje en `docs/data_lineage.md`.
2. **Cierre del `README.md` (30% de la calificación):**
   - *(Ya hecha la Tabla de Contenidos y actualizada la sección de Hive en `README.md`.)*
   - Reemplazar el placeholder `[N] eventos en 60 segundos ([X] eventos/segundo)` en `README.md` (~línea 287) corriendo `python ingestion/explore_stream.py`.
   - Completar la sección **"Cómo Ejecutar el Proyecto"** agregando los pasos de Hadoop, Hive y `./analytics/run_pipeline.sh --validate`.
   - Agregar la sección de **Análisis de Resultados, Hallazgos, Gráficas y Trazabilidad/Linaje del Dato** con números reales + impacto de negocio/proyecto.
   - Corregir el typo suelto `ura` en `README.md` (~línea 220) debajo del diagrama Mermaid.
3. **Presentación final (30% de la calificación):**
   - Grabar video corto (o preparar demo en vivo) del failover de MongoDB.
   - Contar la historia completa: evento crudo → pipeline distribuido → *"¿es real este volumen?"* (linaje + hallazgos + validación `4/4`).
   - Ensayar y asegurar que todos los integrantes respondan preguntas de arquitectura y Teorema CAP (CP).

---

## 6. Orden Exacto de Ejecución End-to-End

```bash
# 0. Primera vez en la máquina (si no existen .env ni mongo-keyfile)
cp .env.example .env
openssl rand -base64 756 > infrastructure/mongo-keyfile && chmod 400 infrastructure/mongo-keyfile

# 1. MongoDB sharded cluster (desde la raíz)
cd infrastructure && docker compose up -d && ./init-cluster.sh && cd ..

# 2. Capturar datos reales de Binance (dejar correr varios minutos/horas)
python ingestion/consumer.py

# 3. Hadoop HDFS (crea red pipeline_net)
docker compose -f hadoop/docker-compose.yml up -d

# 4. Apache Hive + Postgres Metastore
docker compose -f analytics/docker-compose.hive.yml up -d --build

# 5. Ejecutar todo el pipeline analítico (exportación + Hive Parquet + Q1-Q7 + gráficas + linaje + validación)
./analytics/run_pipeline.sh --validate
```

---

## 7. Reglas de Colaboración para Agentes IA y Compañeros

- **No editar la carpeta de otro compañero** sin coordinar (`infrastructure/`, `ingestion/`, `hadoop/`, `analytics/`).
- **No inventar resultados numéricos ni gráficas sintéticas** en el `README.md`: primero correr el pipeline con Docker y usar salidas reales de `analytics/results/`.
- **No subir archivos pesados** (`.env`, `mongo-keyfile`, `analytics/data_export/`, `analytics/results/`, `ingestion/metrics/` ya están en `.gitignore`).
