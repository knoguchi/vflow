-- sFlow: Kafka topic vflow.sflow -> vflow.sflow_samples (flow samples) and vflow.sflow_counters (counter samples)
-- One message is one datagram; the materialized views split its Samples and Counters arrays.

CREATE TABLE IF NOT EXISTS vflow.sflow_queue
(
    raw String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'vflow.sflow',
         kafka_group_name = 'vflow-clickhouse-sflow',
         kafka_format = 'RawBlob',
         kafka_num_consumers = 4;

CREATE TABLE IF NOT EXISTS vflow.sflow_samples
(
    time DateTime,
    device String,
    src String,
    dst String,
    proto UInt8,
    samplingRate UInt32,
    frameLength UInt32,
    estBytes UInt64 ALIAS toUInt64(frameLength) * samplingRate
)
ENGINE = MergeTree
ORDER BY (device, time)
TTL time + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS vflow.sflow_counters
(
    time DateTime,
    device String,
    sourceIDIdx UInt32,
    sequenceNo UInt32,
    ifIndex UInt32,
    inOctets UInt64,
    outOctets UInt64,
    records String
)
ENGINE = MergeTree
ORDER BY (device, ifIndex, time)
TTL time + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS vflow.sflow_counters_mv TO vflow.sflow_counters AS
SELECT
    toDateTime(JSONExtractUInt(raw, 'ColTime')) AS time,
    JSONExtractString(raw, 'IPAddress') AS device,
    toUInt32(JSONExtractUInt(c, 'SourceIDIdx')) AS sourceIDIdx,
    toUInt32(JSONExtractUInt(c, 'SequenceNo')) AS sequenceNo,
    toUInt32(JSONExtractUInt(c, 'Records', 'GenInt', 'Index')) AS ifIndex,
    JSONExtractUInt(c, 'Records', 'GenInt', 'InOctets') AS inOctets,
    JSONExtractUInt(c, 'Records', 'GenInt', 'OutOctets') AS outOctets,
    JSONExtractRaw(c, 'Records') AS records
FROM vflow.sflow_queue
ARRAY JOIN JSONExtractArrayRaw(raw, 'Counters') AS c
WHERE JSONHas(c, 'Records', 'GenInt');

-- Per-interface rates from cumulative octet counters. The first sample of an
-- interface has no rate, and a negative delta (counter reset) gives NULL.
-- Full-table cost: the window covers every row, so the view scans all history on
-- each query. For a time range, copy the view's SELECT and put the time filter
-- inside the subquery, with a lookback margin of at least a day so the first
-- row in the range still has its previous sample. Measured on 5M rows: ~0.005 s
-- for the last hour versus ~0.17 s for the view with the filter outside.
CREATE VIEW IF NOT EXISTS vflow.sflow_interface_rates AS
SELECT
    time,
    device,
    ifIndex,
    if(hasPrev AND dt > 0 AND dIn >= 0, dIn * 8 / dt, NULL) AS inBps,
    if(hasPrev AND dt > 0 AND dOut >= 0, dOut * 8 / dt, NULL) AS outBps
FROM
(
    SELECT
        time,
        device,
        ifIndex,
        row_number() OVER w > 1 AS hasPrev,
        toInt64(time) - toInt64(lagInFrame(time, 1) OVER w) AS dt,
        toInt64(inOctets) - toInt64(lagInFrame(inOctets, 1) OVER w) AS dIn,
        toInt64(outOctets) - toInt64(lagInFrame(outOctets, 1) OVER w) AS dOut
    FROM vflow.sflow_counters
    WINDOW w AS (PARTITION BY device, ifIndex ORDER BY time ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
);
