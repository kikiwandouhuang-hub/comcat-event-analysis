# -*- coding: utf-8 -*-
"""
30_to_es.py —— 把 Hive 里的结果表灌进 Elasticsearch（走 REST 的 _bulk 接口，不依赖任何额外 jar）

每个索引的映射按 Spark 的列类型自动生成：字符串 -> keyword，整数 -> long，小数 -> double；
有经纬度的表额外生成 location（geo_point），有 ts 的表额外生成 time（date，epoch_second），
这两个字段是 Kibana 地图和时间轴要用的。

用法
  spark-submit 30_to_es.py --es http://localhost:9200
  spark-submit 30_to_es.py --only quake_event,quake_grid --event-min-mag 4.0
"""
from __future__ import print_function, division

import argparse
import decimal
import json
import math

from urllib.request import Request, urlopen
from urllib.error import HTTPError

from pyspark.sql import SparkSession

DB = "quake"
# (索引名, 取数 SQL, 文档 _id 用的列, (纬度列, 经度列), 时间列)
JOBS = [
    ("quake_type_count", "SELECT * FROM {db}.ads_type_count", ["event_type"], None, None),
    ("quake_hour_dist", "SELECT * FROM {db}.ads_hour_dist", ["type_group", "local_hour"], None, None),
    ("quake_dow_dist", "SELECT * FROM {db}.ads_dow_dist", ["type_group", "local_dow"], None, None),
    ("quake_year_trend", "SELECT * FROM {db}.ads_year_trend", ["yr", "type_group"], None, None),
    ("quake_net_blast", "SELECT * FROM {db}.ads_net_blast", ["net"], None, None),
    ("quake_grid", "SELECT * FROM {db}.ads_daynight_grid", ["glat1", "glon1"],
     ("center_lat", "center_lon"), None),
    ("quake_model_summary", "SELECT * FROM {db}.ads_model_summary",
     ["exp_id", "model", "feature_set", "split_type", "neg_ratio"], None, None),
    ("quake_feature_importance", "SELECT * FROM {db}.ads_feature_importance", ["feature"], None, None),
    ("quake_bvalue", "SELECT * FROM {db}.ads_bvalue", ["net", "variant"], None, None),
    ("quake_suspect", "SELECT * FROM {db}.ads_suspect_blast", ["event_id"],
     ("latitude", "longitude"), "ts"),
    # 明细地图层：全部爆破和其他非地震事件 + 震级不小于阈值的地震（全量明细太大，没必要都进 ES）
    ("quake_event",
     "SELECT event_id, ts, latitude, longitude, depth, mag, net, event_type, type_group, "
     "local_hour, local_dow, is_daytime, yr FROM {db}.dwd_quake_event "
     "WHERE type_group <> 'earthquake' OR mag >= {minmag}",
     ["event_id"], ("latitude", "longitude"), "ts"),
]


def http(method, url, body=None, ctype="application/json"):
    data = body.encode("utf-8") if body is not None else None
    req = Request(url, data=data, method=method, headers={"Content-Type": ctype})
    try:
        return urlopen(req, timeout=120).read().decode("utf-8")
    except HTTPError as e:
        return "HTTP %d %s" % (e.code, e.read().decode("utf-8", "replace")[:300])


def es_type(spark_type):
    t = spark_type.lower()
    if t in ("int", "bigint", "smallint", "tinyint", "long", "integer"):
        return "long"
    if t in ("double", "float") or t.startswith("decimal"):
        return "double"
    return "keyword"


def clean(v):
    if isinstance(v, decimal.Decimal):          # DECIMAL 列转成普通小数，否则无法序列化成 JSON
        v = float(v)
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return None
    return v


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--es", default="http://localhost:9200")
    ap.add_argument("--only", default="", help="只灌指定索引，逗号分隔")
    ap.add_argument("--event-min-mag", type=float, default=4.0)
    ap.add_argument("--batch", type=int, default=2000)
    args = ap.parse_args()
    es = args.es.rstrip("/")
    only = set(x.strip() for x in args.only.split(",") if x.strip())

    spark = (SparkSession.builder.appName("quake_to_es").enableHiveSupport().getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    existing = set(t.name for t in spark.catalog.listTables(DB))

    for index, sql, id_cols, geo, tcol in JOBS:
        if only and index not in only:
            continue
        table = sql.split("{db}.")[1].split()[0]
        if table not in existing:
            print("跳过 %s（表 %s 还没生成）" % (index, table))
            continue
        df = spark.sql(sql.format(db=DB, minmag=args.event_min_mag))
        props = dict((name, {"type": es_type(dtype)}) for name, dtype in df.dtypes)
        if geo:
            props["location"] = {"type": "geo_point"}
        if tcol:
            props["time"] = {"type": "date", "format": "epoch_second"}
        mapping = {"settings": {"number_of_shards": 1, "number_of_replicas": 0},
                   "mappings": {"properties": props}}
        http("DELETE", es + "/" + index)                       # 全量覆盖：先删后建
        print("建索引 %s：%s" % (index, http("PUT", es + "/" + index, json.dumps(mapping))[:80]))

        cols = df.columns
        buf, n, n_err = [], 0, 0

        def flush():
            resp = http("POST", es + "/_bulk", "\n".join(buf) + "\n", "application/x-ndjson")
            try:
                if json.loads(resp).get("errors"):
                    return 1
            except ValueError:
                print("  bulk 返回异常：" + resp[:200])
                return 1
            return 0

        for row in df.toLocalIterator():
            doc = dict((c, clean(row[c])) for c in cols)
            if geo and doc.get(geo[0]) is not None and doc.get(geo[1]) is not None:
                doc["location"] = {"lat": doc[geo[0]], "lon": doc[geo[1]]}
            if tcol and doc.get(tcol) is not None:
                doc["time"] = int(doc[tcol])
            action = {"index": {"_index": index}}
            if id_cols:
                action["index"]["_id"] = "_".join(str(doc[c]) for c in id_cols)
            buf.append(json.dumps(action))
            buf.append(json.dumps(doc))
            n += 1
            if len(buf) >= 2 * args.batch:
                n_err += flush()
                buf = []
        if buf:
            n_err += flush()
        http("POST", es + "/" + index + "/_refresh")
        print("  写入 %d 条，出错批次 %d，ES 计数：%s"
              % (n, n_err, http("GET", es + "/" + index + "/_count")))
    spark.stop()


if __name__ == "__main__":
    main()
