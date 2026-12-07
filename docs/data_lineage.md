# Linaje de Datos (Data Lineage) — Evento Real End-to-End

Seguimiento de una misma operación real (`BTCUSDT`, `agg_trade_id = 4156269622`) a través de las 4 capas del pipeline analítico:

| Capa | Tabla / Origen | Representación del Evento |
| :--- | :--- | :--- |
| **1. Raw (Bronze)** | MongoDB → HDFS (`raw_trades`) | `{"_id":{"$oid":"6b163ba9856025e17c1e7839"},"e":"aggTrade","E":1796619177980,"s":"BTCUSDT","a":4156269622,"p":"47429.43000000","q":"0.00036000","f":6990377372,"l":6990377374,"T":1796619177979,"m":true,"M":true,"ingested_at":{"$date":"2026-12-07T04:52:57.977Z"}}` |
| **2. Clean (Silver)** | `clean_trades` (Parquet) | `price = 47429.430000000000000000`, `qty = 0.000360000000000000`, `trade_ts = 2026-12-07 04:52:57`, `is_buyer_maker = true` |
| **3. Enriched (Silver+)** | `enriched_trades` (JOIN `static_token_metadata`) | `asset = Bitcoin`, `category = Layer 1 - Store of Value`, `notional_usdt = 17.0746` |
| **4. Insight (Gold)** | `features_1min` (Parquet) | `window = 2026-12-07 04:52:00`, `trade_count = 1151`, `pct_repeated_size = 0.7541`, **`anomaly_score = 2/4`** |
