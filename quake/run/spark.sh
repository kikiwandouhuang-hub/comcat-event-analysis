#!/bin/bash
set -euo pipefail
export PYTHONPATH=/tmp/pylib OPENBLAS_NUM_THREADS=1 PYSPARK_PYTHON=python3
export PATH=/opt/spark/bin:$PATH
cd /tmp/"${MODE:-formal}"
options=(--master "local[${CORES:-8}]" --driver-memory "${MEM:-4g}" --conf spark.ui.enabled=false --conf spark.ui.showConsoleProgress=false --conf spark.sql.shuffle.partitions=24 --conf spark.sql.warehouse.dir=/user/hive/warehouse --conf spark.sql.ansi.enabled=false --conf spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=8)
if [[ ${MODE:-formal} == formal ]]; then
 options+=(--conf spark.hadoop.fs.defaultFS=hdfs://qr-hdfs:9000)
fi
if [[ "$1" == sql ]]; then
 shift
 cat "$@" > step.sql
 spark-sql "${options[@]}" -f step.sql
else
 spark-submit "${options[@]}" "$@"
fi
