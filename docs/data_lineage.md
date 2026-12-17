# Linaje de Datos (Data Lineage) — Evento Real End-to-End

Seguimiento de una misma operación real (`ETHUSDT`, `agg_trade_id = 2151098804`) a través de las 4 capas del pipeline analítico:

| Capa | Tabla / Origen | Representación del Evento |
| :--- | :--- | :--- |
| **1. Raw (Bronze)** | MongoDB → HDFS (`raw_trades`) | `{"_id":{"$oid":"6b222af8368772c11fa6a0d8"},"e":"aggTrade","E":1797401336953,"s":"ETHUSDT","a":2151098804,"p":"1405.28000000","q":"0.01860000","f":4596018949,"l":4596018953,"T":1797401336953,"m":true,"M":true,"ingested_at":{"$date":"2026-12-16T06:08:56.245Z"}}` |
| **2. Clean (Silver)** | `clean_trades` (Parquet) | `price = 1405.28000000`, `qty = 0.01860000`, `trade_ts = 2026-12-16 06:08:56`, `is_buyer_maker = true` |
| **3. Enriched (Silver+)** | `enriched_trades` (JOIN `static_token_metadata`) | `asset = Ethereum`, `category = Layer 1 - Smart Contracts`, `notional_usdt = 26.1382` |
| **4. Insight (Gold)** | `features_1min` (Parquet) | `window = 2026-12-16 06:08:00`, `trade_count = 382`, `pct_repeated_size = 0.5288`, **`anomaly_score = 4/4`** |
