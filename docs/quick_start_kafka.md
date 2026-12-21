# Install vFlow with Kafka - Linux

## Download and install vFlow 
### Debian Package
Build the package from source (needs Go and `dpkg-deb`), then install it:
```
git clone https://github.com/knoguchi/vflow.git
cd vflow
make dpkg
sudo dpkg -i scripts/vflow-*-amd64.deb
```
Release packages are listed at https://github.com/knoguchi/vflow/releases.
## Download Kafka
```
wget https://downloads.apache.org/kafka/4.4.0/kafka_2.13-4.4.0.tgz
tar -xzf kafka_2.13-4.4.0.tgz
cd kafka_2.13-4.4.0
```
Kafka 4.x runs without ZooKeeper (KRaft mode). Format the storage once, then start the server:
```
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
bin/kafka-storage.sh format --standalone -t "$KAFKA_CLUSTER_ID" -c config/server.properties
bin/kafka-server-start.sh config/server.properties
```
## vFlow - start service
```
service vflow start
```

## vFlow - load generator
```
vflow_stress -sflow-rate-limit 1 -ipfix-rate-limit 1 &
```

## Consume IPFIX topic from Kafka
```
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic vflow.ipfix
```
