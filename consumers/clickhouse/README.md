## Clickhouse, Apache Kafka
ClickHouse is an open source column-oriented database management system capable of real time generation of analytical data reports using SQL queries. ClickHouse's performance exceeds comparable column-oriented DBMS currently available on the market. It processes hundreds of millions to more than a billion rows and tens of gigabytes of data per single server per second. ClickHouse uses all available hardware to it's full potential to process each query as fast as possible. The peak processing performance for a single query (after decompression, only used columns) stands at more than 2 terabytes per second. (https://clickhouse.com/)
![Alt text](/docs/imgs/clickhouse.jpeg?raw=true "vFlow")
The below clickhouse setup needs a ZooKeeper or ClickHouse Keeper server; a replica is optional.

### Configuration (/etc/clickhouse-server/config.xml)
Configure at least a zookeeper host (replica server is optional)

```
<zookeeper>
    <node index="1">
        <host>zk001</host>
        <port>2181</port>
    </node>
    <session_timeout_ms>1000</session_timeout_ms>
</zookeeper>

<remote_servers>
    <logs>
        <shard>
            <weight>1</weight>
            <internal_replication>false</internal_replication>
            <replica>
                <host>CLICKHOUSE_SRV1</host>
                <port>9000</port>
            </replica>
        </shard>
    </logs>
</remote_servers>    
```

Each server also needs `shard` and `replica` macros in `config.xml`, which the table's Keeper path uses:
```
<macros>
    <shard>01</shard>
    <replica>replica1</replica>
</macros>
```

### Create Database and Table
The schema is in [schema.sql](schema.sql):
```
clickhouse-client --multiquery < schema.sql
```

### Build Kafka Consumer
From the repository root:
```
go build -o vflow-clickhouse ./consumers/clickhouse
```

### Benchmark Details
I tried it with two clickhouse servers, one for ingest and one for query. they had below hardware information and you can see the below results based on the above database configuration.

Hardware
- CPU Intel Core Processor (Haswell, no TSX) cores = 8, 2.6GHz, x86_64
- Memory 16G
- Drive SSD in software RAID

![Alt text](/docs/imgs/clickhouse_s1.png?raw=true "vFlow")
![Alt text](/docs/imgs/clickhouse_s2.png?raw=true "vFlow")
