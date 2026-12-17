# Guion de Presentación Final (≈15 min, 4 integrantes)

**Historia a contar:** evento crudo → pipeline distribuido → "¿es real este volumen?"

## Preparación (antes de entrar)
- Docker Desktop abierto, 16 contenedores arriba (`docker ps`).
- Dashboard gráfico en vivo corriendo (`.venv/bin/python dashboard/app.py --open` en http://localhost:8050) para proyectar los 16 nodos, tickers en tiempo real, failover CP, RBAC y resultados `Q1`–`Q7`.
- Consumidor corriendo desde el botón **"▶ Iniciar Ingesta en Vivo"** del dashboard (o en terminal con `python ingestion/consumer.py`).
- Pestañas listas: http://localhost:8050, README, http://localhost:9870 y http://localhost:10002.

## Reparto y tiempos

| Min | Quién | Tema | Qué mostrar |
| :-- | :-- | :-- | :-- |
| 0:00–2:00 | Integrante 1 | Problema y stream | Wash trading; Binance `aggTrade` + `bookTicker`, 5 pares, 14 atributos, 138.5 ev/s (8,309 en 60 s). Un evento JSON crudo. |
| 2:00–6:00 | Integrante 2 | Ingesta MongoDB | Diagrama de arquitectura; 3 config + 2 shards × 3 nodos + mongos; `w: majority`; RBAC (admin / ingestor / analyst); CAP = CP. **Demo failover**: `docker stop` del primario, nuevo primario en segundos, consumidor sigue. Prueba de carga: 833,419 recibidos = 833,419 guardados. |
| 6:00–10:00 | Integrante 3 (Hive) | Capa analítica | MongoDB → `mongoexport` (analyst) → HDFS (2 DataNodes, replicación 2) → Hive. Tablas raw → clean → enriched → `features_1min` (Parquet). Ejecutar `./analytics/demo_exam.sh`. |
| 10:00–13:30 | Integrante 4 | Resultados | Gráficas Q1–Q6; hallazgos (BTC 0.00012 repetido 264,775 veces; BTC 15.95x volumen con ΔP +0.00166%; 2,212 ventanas alerta ≥3); validación sintética 4/4 vs 0/4. |
| 13:30–15:00 | Todos | Linaje y cierre | Un trade ETHUSDT (`2151098804`): raw → clean → enriched → `anomaly_score 4/4`. Limitaciones y ética. |

## Guion del integrante de Hive (≈4 min)
"Mi parte conecta MongoDB con la analítica. Exporto con el usuario de solo lectura `analyst`, por mínimo privilegio, y cargo los JSON a HDFS, que replica cada bloque en dos DataNodes. Hive lee esos archivos con tablas externas (raw) sin duplicar datos. Luego limpio: parseo el JSON, convierto precio y cantidad a decimal, deduplico por símbolo e ID de trade y calculo el spread. Enriquezco con un CSV estático de metadatos de los tokens. Por último agrego por minuto y par: volumen, % de tamaños repetidos, % de compradores agresivos y un `anomaly_score` de 0 a 4. Guardo todo en Parquet con Snappy, por eso las consultas son rápidas. Se corre con un comando, `run_pipeline.sh`, y lo valido con un wash trading sintético que da 4/4 contra 0/4 en uno orgánico."

## Preguntas probables y respuestas cortas
- **¿Por qué CP?** En una partición, MongoDB pausa escrituras unos segundos mientras elige primario, pero nunca acepta datos contradictorios. Un trade duplicado o perdido contaminaría la detección.
- **¿Cómo evitan duplicados?** Índice único `{s, a}` (también shard key) + reconexión que ignora error 11000.
- **¿Cómo evitan pérdida?** `w: majority`, buffers que no se limpian ante error y chequeo de continuidad de IDs `a`.
- **¿Por qué shard key `{s, a}`?** Alta cardinalidad, distribuye por símbolo y garantiza unicidad.
- **¿Por qué Hive y no Spark?** SQL declarativo sobre HDFS, suficiente para limpieza y agregación; cumple OLAP.
- **¿Por qué Parquet?** Columnar y comprimido: lee solo las columnas necesarias.
- **¿Qué tan confiable es el `anomaly_score`?** Es probabilístico: el stream no trae IDs de cuenta; es una sospecha, no una prueba.
- **¿Qué limitaciones hay?** Ventana acotada (~2 días / 1,698 min efectivos), 5 pares líquidos, una sola fuente.
- **¿Seguridad?** Keyfile entre nodos, RBAC, `.env` y keyfile fuera de Git.

## Ensayo
1. Cronometrar con todo el equipo; ajustar a ≤15 min.
2. Probar el failover una vez completo antes de exponer (`ingestion/prueba_failover.ps1` en Windows, o `docker stop` / `docker start` manual).
3. Plan B: tener capturas o video corto del failover y de `demo_exam.sh` por si falla Docker.
4. Cada integrante debe saber explicar CAP y el diagrama completo.
