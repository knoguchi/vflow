# ClickHouse Kafka engine schemas

ClickHouse reads vFlow's Kafka topics directly with the `Kafka` table engine, so no separate process is needed. Each protocol has its own topic, Kafka table, materialized view, and target table.

| Protocol | Kafka topic | Kafka table | Materialized view | Target table |
|---|---|---|---|---|
| IPFIX | `vflow.ipfix` | `vflow.ipfix_flows_queue` | `vflow.ipfix_flows_mv` | `vflow.ipfix_flows` |
| NetFlow v5 | `vflow.netflow5` | `vflow.netflow5_queue` | `vflow.netflow5_mv` | `vflow.netflow5_flows` |
| NetFlow v9 | `vflow.netflow9` | `vflow.netflow9_flows_queue` | `vflow.netflow9_flows_mv` | `vflow.netflow9_flows` |
| sFlow samples | `vflow.sflow` | `vflow.sflow_queue` | `vflow.sflow_samples_mv` | `vflow.sflow_samples` |
| sFlow counters | `vflow.sflow` | `vflow.sflow_queue` | `vflow.sflow_counters_mv` | `vflow.sflow_counters` |

Each Kafka table reads raw message bodies (`kafka_format = 'RawBlob'`). A materialized view parses each message with the JSON functions and writes one row per flow record (or per counter sample) into its target table.

Schema files:

- [schema/ipfix.sql](schema/ipfix.sql): IPFIX flow records.
- [schema/netflow_v5.sql](schema/netflow_v5.sql): NetFlow v5 flow records.
- [schema/netflow_v9.sql](schema/netflow_v9.sql): NetFlow v9 flow records.
- [schema/sflow.sql](schema/sflow.sql): sFlow flow samples and counter samples. One sFlow message holds both `Samples` and `Counters` arrays, so two materialized views split them into separate tables.

Counter rates are computed at query time by the `vflow.sflow_interface_rates` view, which uses `lagInFrame` over the stored interface octet counters. The first sample of an interface and any counter reset give NULL. For a time range, put the time filter inside the window's subquery with a lookback of at least a day; see the comment in `schema/sflow.sql`.

Apply a file with:

```
clickhouse-client --multiquery < schema/ipfix.sql
```

Each file uses `IF NOT EXISTS`, so reapplying it is safe.

Notes:

- Target tables use `MergeTree`, not `ReplicatedMergeTree`. They are not replicated across servers.
- Target tables keep one day of data (`TTL time + INTERVAL 1 DAY`). For longer retention, add a materialized view that writes to a separate table with a longer TTL.
- Each target table's `device` column is the exporter address (`AgentID`), so records from several routers share a table and stay distinguishable.
- The IPFIX and NetFlow v9 views read only standard fields (no `E` key, meaning no enterprise number). Enterprise-specific fields with the same element ID are ignored.
- The Kafka tables use `kafka_num_consumers = 4`. Set it to the topic's partition count or lower.
- Each Kafka table has its own consumer group, `vflow-clickhouse-<protocol>`. The Go examples in `consumers/` use `mygroup`, so the two never share offsets.
