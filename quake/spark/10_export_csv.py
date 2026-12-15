# -*- coding: utf-8 -*-
"""
10_export_csv.py —— 把 ADS 结果表导出成本地 CSV（带表头），给画图脚本和报告用

只读 ADS，不碰明细。表不存在时跳过并提示，所以任何阶段都可以运行。
用法  spark-submit 10_export_csv.py --out /data/quake/out
"""
from __future__ import print_function, division

import argparse
import csv
import io
import os

from pyspark.sql import SparkSession

DB = "quake"
TABLES = [
    "ads_overview", "ads_type_count", "ads_hour_dist", "ads_dow_dist", "ads_daynight_grid",
    "ads_net_blast", "ads_year_trend", "ads_model_metrics", "ads_model_summary",
    "ads_feature_importance", "ads_bvalue", "ads_fmd", "ads_suspect_blast",
]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="/data/quake/out")
    args = ap.parse_args()
    if not os.path.isdir(args.out):
        os.makedirs(args.out)

    spark = (SparkSession.builder.appName("quake_export_csv")
             .enableHiveSupport().getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    existing = set(t.name for t in spark.catalog.listTables(DB))
    for t in TABLES:
        if t not in existing:
            print("跳过 %s（还没生成）" % t)
            continue
        df = spark.table(DB + "." + t)
        rows = df.collect()                       # ADS 都是小表，直接拉到 driver
        path = os.path.join(args.out, t + ".csv")
        with io.open(path, "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow(df.columns)
            for r in rows:
                w.writerow(["" if v is None else v for v in r])
        print("%-26s %7d 行 -> %s" % (t, len(rows), path))
    spark.stop()


if __name__ == "__main__":
    main()
