# ClickHouse for production

This directory holds the production way to store vFlow data in ClickHouse.

It is independent of [consumers/clickhouse](../consumers/clickhouse/README.md). The `consumers/` directory contains examples that show how to read vFlow's Kafka topics from Go. Nothing in `clickhouse/` depends on the Go code in `consumers/`, and nothing in `consumers/` is needed to run ClickHouse ingestion.

## Options

- [kafka-engine/](kafka-engine/README.md): ClickHouse reads the Kafka topics itself with the `Kafka` table engine. Use this for production.

Schemas for each protocol live under `kafka-engine/schema/`.
