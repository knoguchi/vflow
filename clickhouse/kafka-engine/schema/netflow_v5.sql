-- NetFlow v5: Kafka topic vflow.netflow5 -> vflow.netflow5_flows
-- One row per decoded data set. Apply with clickhouse-client --multiquery.

CREATE TABLE IF NOT EXISTS vflow.netflow5_queue
(
    raw String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'vflow.netflow5',
         kafka_group_name = 'vflow-clickhouse-netflow5',
         kafka_format = 'RawBlob',
         kafka_num_consumers = 4;

CREATE TABLE IF NOT EXISTS vflow.netflow5_flows
(
    time DateTime,
    device String,
    src String,
    dst String,
    srcPort UInt16,
    dstPort UInt16,
    proto UInt8,
    packets UInt32,
    bytes UInt32,
    srcASN UInt16,
    dstASN UInt16
)
ENGINE = MergeTree
ORDER BY (device, time)
TTL time + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS vflow.netflow5_mv TO vflow.netflow5_flows AS
SELECT
    now() AS time,
    JSONExtractString(raw, 'AgentID') AS device,
    JSONExtractString(f, 'SrcAddr') AS src,
    JSONExtractString(f, 'DstAddr') AS dst,
    toUInt16(JSONExtractUInt(f, 'SrcPort')) AS srcPort,
    toUInt16(JSONExtractUInt(f, 'DstPort')) AS dstPort,
    toUInt8(JSONExtractUInt(f, 'ProtType')) AS proto,
    toUInt32(JSONExtractUInt(f, 'PktCount')) AS packets,
    toUInt32(JSONExtractUInt(f, 'L3Octets')) AS bytes,
    toUInt16(JSONExtractUInt(f, 'SrcAsNum')) AS srcASN,
    toUInt16(JSONExtractUInt(f, 'DstAsNum')) AS dstASN
FROM vflow.netflow5_queue
ARRAY JOIN JSONExtractArrayRaw(raw, 'Flows') AS f;
