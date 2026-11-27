CREATE DATABASE IF NOT EXISTS bronze;

CREATE TABLE IF NOT EXISTS bronze.orders_raw
USING DELTA
LOCATION 's3a://lake/bronze/orders_raw';

