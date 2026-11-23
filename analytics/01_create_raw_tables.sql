-- Creación de la base de datos analítica y tablas externas raw sobre HDFS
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
