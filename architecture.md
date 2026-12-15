# Arquitectura del sistema

```mermaid
flowchart LR
    B["Binance WebSocket<br/>aggTrade + bookTicker<br/>(5 pares)"] --> C["Consumidor Python<br/>ingestion/consumer.py"]
    C -->|"inserts<br/>w: majority"| M["mongos<br/>(router)"]

    subgraph MONGO["Capa de ingesta: MongoDB sharded cluster"]
        M --> CFG["Config servers<br/>cfgRS (3 nodos)"]
        M --> S1["Shard 1<br/>shard1RS<br/>(primario + 2 secundarios)"]
        M --> S2["Shard 2<br/>shard2RS<br/>(primario + 2 secundarios)"]
    end

    S1 --> E["Exportación<br/>(mongoexport)"]
    S2 --> E

    subgraph OLAP["Capa analítica: Hadoop + Hive"]
        E --> H["HDFS<br/>raw_trades, raw_book"]
        H --> CL["Limpieza<br/>clean_trades, clean_book"]
        CL --> EN["Enriquecimiento<br/>+ datasets estáticos"]
        EN --> F["Transformación<br/>features_1min + anomaly_score"]
    end

    F --> R["Consultas analíticas<br/>y hallazgos"]
```

- **Binance → Consumidor:** recibe los eventos en tiempo real por WebSocket.
- **Consumidor → mongos:** cada evento se inserta con `w: "majority"`, por lo que solo se confirma cuando la mayoría de las réplicas del shard lo tienen.
- **mongos:** enruta cada documento al shard correspondiente según la shard key (`{s, a}` para `trades`, `{s, ingested_at}` para `book`).
- **Shards:** cada shard es un replica set de 3 nodos; si cae el primario, se elige uno nuevo automáticamente.
- **Hadoop + Hive:** los datos se exportan a HDFS y se procesan con jobs de Hive para limpieza, enriquecimiento y transformación.
