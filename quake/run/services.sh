#!/bin/bash
set -euo pipefail
umask 077
mkdir -p private
printf '%s' "${MYSQL_ROOT_PASSWORD:?Set MYSQL_ROOT_PASSWORD before export}" >private/mysql-pass
unset MYSQL_ROOT_PASSWORD
docker run -d --name qr-db --network qr1214 --network-alias mysql -v "$PWD/private/mysql-pass:/run/mysql-pass:ro" -e MYSQL_ROOT_PASSWORD_FILE=/run/mysql-pass -e MYSQL_ROOT_HOST=% mysql:8.0 --innodb-buffer-pool-size=100M --performance-schema=OFF
docker cp private/mysql-pass qr-hive:/tmp/qr-pass
docker run -d --name qr-es --network qr1214 -p 127.0.0.1:19214:9200 -e discovery.type=single-node -e xpack.security.enabled=false -e ingest.geoip.downloader.enabled=false -e ES_JAVA_OPTS="-Xms512m -Xmx512m" docker.elastic.co/elasticsearch/elasticsearch:7.17.28
docker run -d --name qr-kib --network qr1214 -p 127.0.0.1:15614:5601 -e ELASTICSEARCH_HOSTS=http://qr-es:9200 -e TELEMETRY_ENABLED=false -e NEWSFEED_ENABLED=false -e MAP_INCLUDEELASTICMAPSSERVICE=false -e XPACK_SECURITY_ENABLED=false docker.elastic.co/kibana/kibana:7.17.28
