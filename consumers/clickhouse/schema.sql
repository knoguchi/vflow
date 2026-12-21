CREATE DATABASE IF NOT EXISTS vflow;

CREATE TABLE IF NOT EXISTS vflow.samples
(
    date Date,
    time DateTime,
    device String,
    src String,
    dst String,
    srcASN UInt64,
    dstASN UInt64,
    proto UInt8
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/samples', '{replica}')
PARTITION BY toYYYYMMDD(date)
ORDER BY (src, time);
