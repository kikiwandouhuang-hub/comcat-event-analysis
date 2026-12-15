#!/bin/bash
set -euo pipefail
total=$(awk -F, 'NR>1{s+=$3}END{print s}' input/_manifest.csv)
test "$(wc -l <input/_manifest.csv)" -eq 324
echo "Download rows $total"
for attempt in {1..120}; do
  docker exec qr-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server qr-kafka:9092 --topic quake_events | tee logs/offset.txt
  n=$(awk -F: '{s+=$3}END{print s}' logs/offset.txt)
  [[ "$n" -eq "$total" ]] && break
  if [[ "$n" -gt "$total" ]]; then echo 'unexpected additional records'; exit 1; fi
  sleep 5
done
test "$n" = "$total"
docker exec qr-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server qr-kafka:9092 --topic quake_events --from-beginning --timeout-ms 90000 --max-messages "$total" >stage/events.tsv
python3 quake/scripts/03_audit.py input stage/events.tsv | tee logs/audit.log
docker exec qr-hdfs bash -c 'set -e
hdfs dfs -put /stage/events.tsv /quake/ods_kafka/quake_event/
cat /raw/usgs_*.tsv | hdfs dfs -put - /quake/ods/quake_event/direct.tsv
hdfs dfs -count /quake/ods*/quake_event'
