#!/bin/bash
set -euo pipefail
for n in 21 22 23 24 10; do
 case $n in
 21) args="--exp all --folds 5 --log-csv /stage/folds.csv";;
 24) args="--out /stage/lite_lr.json";;
 10) args="--out /stage/out";;
 *) args="";;
 esac
 docker exec qr-spark bash -c "bash /code/run/spark.sh /code/spark/${n}*.py $args" >logs/fit$n.log 2>&1
done
