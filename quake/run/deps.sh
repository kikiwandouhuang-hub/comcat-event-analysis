#!/bin/bash
set -euo pipefail
mkdir -p lib/flume
if ! docker image inspect course-flume:1.11.0 >/dev/null 2>&1; then
  curl -fsSL --retry 3 https://archive.apache.org/dist/flume/1.11.0/apache-flume-1.11.0-bin.tar.gz \
    -o lib/flume/apache-flume-1.11.0-bin.tar.gz
  docker build -f quake/run/Dockerfile.flume -t course-flume:1.11.0 lib/flume
fi
curl -fsSL --retry 3 https://archive.apache.org/dist/sqoop/1.4.7/sqoop-1.4.7.bin__hadoop-2.6.0.tar.gz -o lib/sqoop.tgz
maven=https://repo.maven.apache.org/maven2
curl -fsSL --retry 3 "$maven/com/mysql/mysql-connector-j/8.3.0/mysql-connector-j-8.3.0.jar" -o lib/mysql.jar
curl -fsSL --retry 3 "$maven/commons-lang/commons-lang/2.6/commons-lang-2.6.jar" -o lib/commons-lang-2.6.jar
shasum -a 256 -c quake/run/deps.sha256
case "$(docker version --format '{{.Server.Arch}}')" in
  arm64) arch=aarch64;;
  amd64) arch=x86_64;;
  *) echo 'Requires a Linux arm64 or amd64 Docker engine'; exit 1;;
esac
python3 -m pip download --only-binary=:all: --python-version 310 --implementation cp \
 --platform "manylinux2014_$arch" --abi cp310 --no-deps -d lib numpy==1.26.4 pandas==2.2.3 \
 pytz==2025.2 python-dateutil==2.9.0.post0 tzdata==2025.2 six==1.17.0
