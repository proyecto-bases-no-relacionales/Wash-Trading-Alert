# Dashboard Gráfico en Vivo (`http://localhost:8050`)

Interfaz web ligera para visualizar y controlar en tiempo real la ejecución completa del pipeline distribuido (**Binance WebSocket → MongoDB Sharded Cluster CP → Hadoop HDFS → Apache Hive 4**).

## Características
- **Cero dependencias adicionales ni consumo en Docker:** utiliza únicamente `http.server` de Python + `pymongo` + `python-dotenv` (~25 MB de RAM en host) y HTML/CSS/SVG nativo sin CDNs externos.
- **Mapa en vivo de los 16 contenedores:** muestra el estado de `mongos`, `cfgRS`, `shard1RS`, `shard2RS`, NameNode/DataNodes de HDFS y servicios de Hive, destacando en tiempo real qué nodo es `★PRIMARY`, `·SEC`, `⚡ELECTION` o `✕DOWN`.
- **Verdad operativa y cinta en tiempo real:** consulta `mongos` cada 2 segundos usando el usuario de solo lectura `analyst` y mide la latencia `IXSCAN` en milisegundos para los 5 activos (`BTCUSDT`, `ETHUSDT`, `BNBUSDT`, `SOLUSDT`, `XRPUSDT`).
- **Controles interactivos para demostración:**
  - Iniciar / detener `ingestion/consumer.py` viendo sus lotes en vivo.
  - Ejecutar las 4 pruebas de control de accesos **RBAC** en un clic.
  - Simular caída del nodo `PRIMARY` de `shard1RS` y restaurarlo para demostrar **failover CP** en vivo.
  - Lanzar `./analytics/demo_exam.sh` o `./analytics/run_pipeline.sh --validate` con salida de terminal en tiempo real.
- **Explorador analítico OLAP (`Q1`–`Q7`):** pestañas interactivas con ranking de calidad de volumen, ventanas `4/4`, lotes repetidos, impacto cero en precio, gráficas PNG y linaje de 4 capas (*Bronze → Silver → Silver+ → Gold*).

## Ejecución

Desde la raíz del repositorio:

```bash
.venv/bin/python dashboard/app.py --open
```

O abrir manualmente en el navegador: **http://localhost:8050**
