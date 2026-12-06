-- Creación de la base de datos analítica, tablas externas raw y dataset estático sobre HDFS
CREATE DATABASE IF NOT EXISTS binance_analytics;
USE binance_analytics;

-- Tabla externa para trades crudos (aggTrade)
CREATE EXTERNAL TABLE IF NOT EXISTS raw_trades (
  raw_json STRING
)
STORED AS TEXTFILE
LOCATION '/proyecto/trades';

-- Tabla externa para libro de órdenes crudo (bookTicker)
CREATE EXTERNAL TABLE IF NOT EXISTS raw_book (
  raw_json STRING
)
STORED AS TEXTFILE
LOCATION '/proyecto/book';

-- Tabla externa para dataset estático de metadatos de tokens (enriquecimiento)
CREATE EXTERNAL TABLE IF NOT EXISTS static_token_metadata (
  symbol STRING,
  base_asset STRING,
  quote_asset STRING,
  asset_name STRING,
  network STRING,
  category STRING,
  market_cap_tier STRING,
  tick_size DECIMAL(18, 8),
  step_size DECIMAL(18, 8)
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/proyecto/static'
TBLPROPERTIES ('skip.header.line.count'='1');
