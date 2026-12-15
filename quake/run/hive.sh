#!/bin/bash
set -eu
cd /tmp
cat /code/conf/hive_settings.hql "$@" >verify.hql
export HADOOP_HEAPSIZE=1700
/opt/hive/bin/beeline -u 'jdbc:hive2://' --silent=true --showHeader=true --outputformat=tsv2 -f /tmp/verify.hql
