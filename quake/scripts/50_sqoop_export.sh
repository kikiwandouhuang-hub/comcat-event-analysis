#!/bin/bash
# =====================================================================
# 50_sqoop_export.sh —— 把 Hive 的 ADS 结果表全量导出到 MySQL
# 做法：每张表先清空 MySQL 目标表，再 sqoop export（结果表都很小，全量覆盖最简单也最不容易出错）
# 用法：bash 50_sqoop_export.sh            导出全部
#       bash 50_sqoop_export.sh ads_bvalue 只导出指定的表
# 连接串、用户名、密码文件沿用第 6 次课的写法，如果你的环境不同，改下面三个变量即可
# =====================================================================
set -eo pipefail
MYSQL_URL="jdbc:mysql://mysql:3306/quake?useUnicode=true&characterEncoding=utf-8&allowPublicKeyRetrieval=true&useSSL=false"
MYSQL_USER="root"
PWD_FILE="file:///tmp/qr-pass"
WAREHOUSE="/user/hive/warehouse/quake.db"

TABLES="ads_overview ads_type_count ads_hour_dist ads_dow_dist ads_daynight_grid ads_net_blast ads_year_trend ads_model_summary ads_feature_importance ads_bvalue ads_suspect_blast"
if [ $# -gt 0 ]; then TABLES="$@"; fi

for t in $TABLES; do
  [[ "$t" =~ ^ads_[a-z_]+$ ]] || exit 1
  echo "==================== $t ===================="
  if ! hdfs dfs -test -d "$WAREHOUSE/$t"; then
    echo "跳过：HDFS 上没有 $WAREHOUSE/$t（该表还没生成）"
    continue
  fi
  # 先清空目标表，保证重复执行不会越导越多
  sqoop eval --connect "$MYSQL_URL" --username "$MYSQL_USER" --password-file "$PWD_FILE" \
        --query "TRUNCATE TABLE $t"
  # Hive 文本表里的空值写成 \N，必须告诉 Sqoop，否则数值列会报解析错误
  sqoop export --connect "$MYSQL_URL" --username "$MYSQL_USER" --password-file "$PWD_FILE" \
        --bindir /tmp/export --outdir /tmp/export --table "$t" \
        --export-dir "$WAREHOUSE/$t" \
        --input-fields-terminated-by '\t' \
        --input-null-string '\\N' --input-null-non-string '\\N' \
        -m 1
  sqoop eval --connect "$MYSQL_URL" --username "$MYSQL_USER" --password-file "$PWD_FILE" \
        --query "SELECT COUNT(*) AS mysql_rows FROM $t" 2>/dev/null | grep -E "[0-9]"
done
