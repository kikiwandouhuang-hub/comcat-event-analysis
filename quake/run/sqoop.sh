#!/bin/bash
set -eu
export JAVA_HOME=/opt/openjdk SQOOP_HOME=/opt/sqoop
export PATH=$JAVA_HOME/bin:$SQOOP_HOME/bin:$PATH
export HADOOP_MAPRED_HOME=/opt/hadoop
mkdir -p /tmp/export
cd /tmp/export
export HADOOP_CLASSPATH="/tmp/export:${HADOOP_CLASSPATH:-}"
bash /code/scripts/50_sqoop_export.sh "$@"
