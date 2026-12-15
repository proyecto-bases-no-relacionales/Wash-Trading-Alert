# Linaje de Datos (Data Lineage) — Evento Real End-to-End

Seguimiento de una misma operación real (`SOLUSDT`, `agg_trade_id = 690491698`) a través de las 4 capas del pipeline analítico:

| Capa | Tabla / Origen | Representación del Evento |
| :--- | :--- | :--- |
| **1. Raw (Bronze)** | MongoDB → HDFS (`raw_trades`) | `{"_id":{"$oid":"6b208d8beea1caea35260f5d"},"e":"aggTrade","E":1797295499902,"s":"SOLUSDT","a":690491698,"p":"55.80000000","q":"0.46500000","f":2120392258,"l":2120392262,"T":1797295499902,"m":false,"M":true,"ingested_at":{"$date":"2026-12-15T00:44:59.844Z"}}` |
| **2. Clean (Silver)** | `clean_trades` (Parquet) | `price = 55.80000000`, `qty = 0.46500000`, `trade_ts = 2026-12-15 00:44:59`, `is_buyer_maker = false` |
| **3. Enriched (Silver+)** | `enriched_trades` (JOIN `static_token_metadata`) | `asset = Solana`, `category = Layer 1 - Smart Contracts`, `notional_usdt = 25.9470` |
| **4. Insight (Gold)** | `features_1min` (Parquet) | `window = 2026-12-15 00:44:00`, `trade_count = 103`, `pct_repeated_size = 0.4272`, **`anomaly_score = 4/4`** |
