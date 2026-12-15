#!/bin/bash
# 在全新的专用 Docker 环境分阶段运行。不会删除已存在的容器或网络。
set -euo pipefail
cd "$(dirname "$0")/../.."
retry() {
  for trial in {1..80}; do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 3
  done
  echo 'Service readiness check timed out' >&2
  return 1
}
if [ "$#" != 1 ]; then echo 'project.sh setup|land|warehouse|fit|export|replay'; exit 2; fi
if [ "$1" != setup ]; then
  test -s stage/network.id && test "$(docker network inspect qr1214 -f '{{.Id}}')" = "$(cat stage/network.id)" || {
    echo "This directory has no matching project network. See the reproduction guide."; exit 1; }
fi
case "$1" in
setup)
  test -s input/_manifest.csv
  docker info >/dev/null
  if docker network inspect qr1214 >/dev/null 2>&1 || [ -n "$(docker ps -aq --filter 'name=^/qr-')" ] || [ -e stage ]; then
    echo 'Existing project resources detected. Use an empty environment for rebuilding.' >&2
    exit 1
  fi
  bash quake/run/deps.sh
  mkdir -p stage/realtime logs
  docker network create qr1214 >stage/network.id
  bash quake/run/ingest.sh
  mounts=(-v "$PWD/quake:/code:ro" -v "$PWD/stage:/stage" -v "$PWD/lib:/deps:ro")
  docker run -d --name qr-spark --hostname qr-spark --network qr1214 -u 0 \
    "${mounts[@]}" --entrypoint /bin/bash spark:3.5.9-java17 -c 'sleep infinity'
  docker exec qr-spark bash -ec 'mkdir -p /tmp/formal /tmp/pylib
    for f in /deps/*.whl; do python3 -m zipfile -e "$f" /tmp/pylib; done
    PYTHONPATH=/tmp/pylib python3 -c "import pandas, numpy"'
  docker run -d --name qr-hive --network qr1214 -u 0 \
    "${mounts[@]}" --entrypoint bash apache/hive:4.0.0 -c 'sleep infinity'
  docker cp qr-flume:/opt/java/openjdk - | docker cp - qr-hive:/opt/
  docker exec qr-hive bash -ec 'cp /code/conf/core-site.xml /opt/hadoop/etc/hadoop/
    cd /tmp
    /opt/hive/bin/schematool -dbType derby -initSchema
    tar -xzf /deps/sqoop.tgz
    ln -s /tmp/sqoop-1.4.7.bin__hadoop-2.6.0 /opt/sqoop
    cp /deps/*.jar /opt/sqoop/lib/'
  ;;
land)
  bash quake/run/land.sh | tee logs/land.log
  cmp monthly_audit.csv results/monthly_audit.csv || echo "Catalog differs from the published monthly snapshot"
  ;;
warehouse)
  test -s stage/events.tsv
  docker exec qr-hive bash -c 'bash /code/run/hive.sh /code/sql/0[1-6]*sql' >logs/hive.log 2>&1
  docker exec qr-spark bash -c 'bash /code/run/spark.sh sql /code/sql/0[1-6]*sql /code/sql/preview.sql' >logs/warehouse.log 2>&1
  tail -7 logs/warehouse.log
  ;;
fit)
  bash quake/run/fit.sh
  docker exec -e MEM=1800m -e CORES=5 qr-spark bash /code/run/spark.sh /code/spark/25_validate.py >logs/validate.log 2>&1
  docker exec qr-hdfs hdfs dfs -get /quake/model/blast_gbt_ts /stage/
  cat stage/diagnostics.json
  ;;
export)
  test -s stage/diagnostics.json
  test ! -e private/mysql-pass
  bash quake/run/services.sh
  retry docker exec qr-db sh -c 'MYSQL_PWD="$(cat /run/mysql-pass)" mysql -h127.0.0.1 -uroot -e "select 1"'
  docker exec -i qr-db sh -c 'MYSQL_PWD="$(cat /run/mysql-pass)" mysql -uroot' <quake/sql/07_mysql_ddl.sql
  docker exec qr-hive bash /code/run/sqoop.sh >logs/sqoop.log 2>&1
  docker exec qr-db sh -c 'MYSQL_PWD="$(cat /run/mysql-pass)" mysqldump -uroot --skip-comments quake' >stage/ads_mysql.sql
  retry curl -fsS http://127.0.0.1:19214/
  docker exec -e MEM=1200m -e CORES=4 qr-spark bash /code/run/spark.sh /code/spark/30_to_es.py --es http://qr-es:9200 >logs/es.log 2>&1
  ;;
replay)
  test -s stage/lite_lr.json
  test ! -e stage/realtime/rt_events.log
  docker exec -d qr-flume bash -c 'flume-ng agent --conf /opt/flume/conf --conf-file /code/conf/quake-flume-rt.conf --name agent2 -Dflume.root.logger=INFO,console -Xmx192m >/tmp/rt.log 2>&1'
  python3 quake/rt/rt_poller.py --replay results/stream.tsv --rate 50 --out stage/realtime/rt_events.log
  n=$(awk 'END{print NR}' results/stream.tsv)
  docker exec qr-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server qr-kafka:9092 \
    --topic quake_realtime --from-beginning --timeout-ms 60000 --max-messages "$n" |
    tee stage/stream.tsv | docker exec -i qr-spark python3 /code/rt/rt_to_es.py --es http://qr-es:9200 --model /stage/lite_lr.json >logs/replay.log
  test "$(awk 'END{print NR}' stage/stream.tsv)" -eq "$n"
  curl -fsS -X POST 'http://127.0.0.1:19214/quake_*/_refresh'
  python3 quake/scripts/51_verify_exports.py stage
  retry curl -fsS http://127.0.0.1:15614/api/status
  cp results/land.geojson stage/
  python3 quake/scripts/60_dashboard.py stage/land.geojson stage/Kibana.ndjson
  echo 'http://127.0.0.1:15614/app/dashboards#/view/comcat-qr-overview'
  ;;
*) echo 'Unknown phase' >&2; exit 2;;
esac
