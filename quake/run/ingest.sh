#!/bin/bash
set -euo pipefail
root="$(pwd)"
docker run -d --name qr-hdfs --hostname qr-hdfs --network qr1214 -u 0 -v "$root/stage:/stage" -v "$root/input:/raw:ro" -v "$root/quake:/code:ro" --entrypoint bash ghcr.io/apache/hadoop:3.5.0 -c 'sleep infinity'
docker exec qr-hdfs bash -c '
set -e
cd /opt/hadoop/etc/hadoop
cp /code/conf/core-site.xml .
cp /code/conf/hdfs-site.xml .
export HADOOP_HEAPSIZE_MAX=384
hdfs namenode -format -nonInteractive >/tmp/format.log 2>&1
hdfs --daemon start namenode
hdfs --daemon start datanode
hdfs dfsadmin -safemode wait
hdfs dfs -mkdir -p /quake/ods/quake_event /quake/ods_kafka/quake_event /user/hive/warehouse /tmp
hdfs dfsadmin -report | head -30
'
docker run -d --name qr-kafka --network qr1214 --network-alias cluster-master --hostname qr-kafka -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://qr-kafka:9092 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@qr-kafka:9093 -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_HEAP_OPTS="-Xmx480m -Xms256m" apache/kafka:4.1.2
docker run -d --name qr-flume --network qr1214 -v "$root/quake:/code:ro" -v "$root/input:/data/quake/raw:ro" -v "$root/stage/realtime:/data/quake/realtime:ro" course-flume:1.11.0
sleep 12
for p in 'quake_events 3' 'quake_realtime 1'; do
 docker exec qr-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server qr-kafka:9092 --create --topic ${p% *} --partitions ${p#* } --replication-factor 1
done
docker exec qr-flume mkdir -p /var/log/flume/quake /var/log/flume/quake_rt
docker exec -d qr-flume bash -c 'flume-ng agent --conf /opt/flume/conf --conf-file /code/conf/quake-flume-batch.conf --name agent1 -Dflume.root.logger=INFO,console -Xmx512m >/tmp/batch.log 2>&1'
