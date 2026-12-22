-- NetFlow v9: Kafka topic vflow.netflow9 -> vflow.netflow9_flows
-- One row per decoded data set. Apply with clickhouse-client --multiquery.

CREATE TABLE IF NOT EXISTS vflow.netflow9_flows_queue
(
    raw String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'vflow.netflow9',
         kafka_group_name = 'vflow-clickhouse-netflow9',
         kafka_format = 'RawBlob',
         kafka_num_consumers = 4;

CREATE TABLE IF NOT EXISTS vflow.netflow9_flows
(
    time DateTime,
    device String,
    src String,
    dst String,
    srcPort UInt16,
    dstPort UInt16,
    proto UInt8,
    packets UInt64,
    bytes UInt64,
    srcASN UInt32,
    dstASN UInt32
)
ENGINE = MergeTree
ORDER BY (device, time)
TTL time + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS vflow.netflow9_flows_mv TO vflow.netflow9_flows AS
SELECT
    now() AS time,
    JSONExtractString(raw, 'AgentID') AS device,
    JSONExtractString(arrayFirst(f -> JSONExtractInt(f, 'I') IN (8, 27) AND JSONExtractInt(f, 'E') = 0, JSONExtractArrayRaw(ds)), 'V') AS src,
    JSONExtractString(arrayFirst(f -> JSONExtractInt(f, 'I') IN (12, 28) AND JSONExtractInt(f, 'E') = 0, JSONExtractArrayRaw(ds)), 'V') AS dst,
    toUInt16(JSONExtractUInt(arrayFirst(f -> JSONExtractInt(f, 'I') IN (7) AND JSONExtractInt(f, 'E') = 0, JSONExtractArrayRaw(ds)), 'V')) AS srcPort,
    toUInt16(JSONExtractUInt(arrayFirst(f -> JSONExtractInt(f, 'I') IN (11) AND JSONExtractInt(f, 'E') = 0, JSONExtractArrayRaw(ds)), 'V')) AS dstPort,
    toUInt8(JSONExtractUInt(arrayFirst(f -> JSONExtractInt(f, 'I') IN (4) AND JSONExtractInt(f, 'E') = 0, JSONExtractArrayRaw(ds)), 'V')) AS proto,
    JSONExtractUInt(arrayFirst(f -> JSONExtractInt(f, 'I') IN (2) AND JSONExtractInt(f, 'E') = 0, JSONExtractArrayRaw(ds)), 'V') AS packets,
    JSONExtractUInt(arrayFirst(f -> JSONExtractInt(f, 'I') IN (1) AND JSONExtractInt(f, 'E') = 0, JSONExtractArrayRaw(ds)), 'V') AS bytes,
    toUInt32(JSONExtractUInt(arrayFirst(f -> JSONExtractInt(f, 'I') IN (16) AND JSONExtractInt(f, 'E') = 0, JSONExtractArrayRaw(ds)), 'V')) AS srcASN,
    toUInt32(JSONExtractUInt(arrayFirst(f -> JSONExtractInt(f, 'I') IN (17) AND JSONExtractInt(f, 'E') = 0, JSONExtractArrayRaw(ds)), 'V')) AS dstASN
FROM vflow.netflow9_flows_queue
ARRAY JOIN JSONExtractArrayRaw(raw, 'DataSets') AS ds;
