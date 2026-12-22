# ClickHouse Kafka consumer (example)

This is an example Go program that reads vFlow's IPFIX Kafka topic and writes rows to ClickHouse. It shows how to build a consumer. It is not the production path.

For production, use the ClickHouse Kafka engine schemas in [clickhouse/](../../clickhouse/README.md). They do not depend on this code.

The example writes to a single `vflow.samples` table, using the replicated schema in [schema.sql](schema.sql). It needs ZooKeeper or ClickHouse Keeper.

Known issue: if the first ClickHouse connection fails at startup, the consumer stops writing but keeps reading Kafka, so messages are consumed without being stored.

```
go build -o vflow-clickhouse ./consumers/clickhouse
./vflow-clickhouse -broker 127.0.0.1:9092 -topic vflow.ipfix
```
