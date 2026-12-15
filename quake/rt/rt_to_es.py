# -*- coding: utf-8 -*-
"""
rt_to_es.py —— 实时消费：从标准输入读 Kafka 消息（每行一个事件），算特征、打分、写入 Elasticsearch

配合 kafka-console-consumer 使用（消费程序 = 命令行消费者 + 本脚本）：
  kafka-console-consumer.sh --bootstrap-server cluster-master:9092 --topic quake_realtime \\
      --group quake_rt_es | python3 rt_to_es.py --es http://localhost:9200 --model lite_lr.json

每条消息做四件事
  1. 解析 24 列 TSV
  2. 计算地方太阳时、是否白天、是否周末（与 DWD 层完全相同的公式）
  3. 用 24_export_lite_lr.py 导出的轻量逻辑回归算爆破概率（没有模型文件就跳过打分）
  4. 以事件号为 _id 写入索引 quake_realtime（同一事件重复到达会被覆盖，天然幂等）
"""
from __future__ import print_function, division

import argparse
import io
import json
import math
import os
import sys

from urllib.request import Request, urlopen
from urllib.error import HTTPError

INDEX = "quake_realtime"
MAPPING = {
    "settings": {"number_of_shards": 1, "number_of_replicas": 0},
    "mappings": {"properties": {
        "event_id": {"type": "keyword"}, "time": {"type": "date", "format": "epoch_second"},
        "location": {"type": "geo_point"}, "depth": {"type": "double"}, "mag": {"type": "double"},
        "mag_type": {"type": "keyword"}, "net": {"type": "keyword"}, "place": {"type": "keyword"},
        "event_type": {"type": "keyword"}, "status": {"type": "keyword"},
        "local_hour": {"type": "long"}, "is_daytime": {"type": "long"},
        "is_weekend": {"type": "long"}, "p_blast": {"type": "double"},
        "pred_label": {"type": "keyword"},
    }},
}


def http(method, url, body=None):
    data = body.encode("utf-8") if body is not None else None
    req = Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        return urlopen(req, timeout=30).read().decode("utf-8")
    except HTTPError as e:
        return "HTTP %d %s" % (e.code, e.read().decode("utf-8", "replace")[:200])


def num(v):
    if v is None or v == "\\N" or v == "":
        return None
    try:
        return float(v)
    except ValueError:
        return None


def parse(line):
    f = line.rstrip("\n").split("\t")
    if len(f) < 24:
        return None
    ts, lat, lon = num(f[2]), num(f[4]), num(f[5])
    if ts is None or lat is None or lon is None or f[0] in ("", "\\N"):
        return None
    ts = int(ts)
    local_ts = ts + int(round(lon * 240))            # 地方太阳时：经度每 1 度 4 分钟
    sod = local_ts % 86400
    dow = (local_ts // 86400 + 4) % 7                # 0 = 周日
    txt = lambda v: None if v == "\\N" else v
    return {
        "event_id": f[0], "time": ts, "location": {"lat": lat, "lon": lon},
        "depth": num(f[6]), "mag": num(f[7]), "mag_type": txt(f[8]), "net": txt(f[13]),
        "place": txt(f[15]), "event_type": txt(f[16]), "status": txt(f[21]),
        "local_hour": sod // 3600,
        "is_daytime": 1 if 28800 <= sod < 64800 else 0,
        "is_weekend": 1 if dow in (0, 6) else 0,
        "_sod": sod,
    }


def score(doc, model):
    """轻量逻辑回归打分，返回负采样校正后的爆破概率"""
    x = {
        "hour_sin": math.sin(2 * math.pi * doc["_sod"] / 86400.0),
        "hour_cos": math.cos(2 * math.pi * doc["_sod"] / 86400.0),
        "is_daytime": float(doc["is_daytime"]),
        "is_weekend": float(doc["is_weekend"]),
        "depth": doc["depth"] if doc["depth"] is not None else model["impute"]["depth"],
        "mag": doc["mag"] if doc["mag"] is not None else model["impute"]["mag"],
    }
    z = model["intercept"] + sum(c * x[name] for c, name in zip(model["coef"], model["features"]))
    z = max(-50.0, min(50.0, z))
    p = 1.0 / (1.0 + math.exp(-z))
    beta = model.get("beta", 1.0)
    return beta * p / (beta * p + 1.0 - p)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--es", default="http://localhost:9200")
    ap.add_argument("--model", default="lite_lr.json")
    args = ap.parse_args()
    es = args.es.rstrip("/")

    model = None
    if os.path.exists(args.model):
        with io.open(args.model, encoding="utf-8") as f:
            model = json.load(f)
        print("已加载轻量模型：" + args.model)
    else:
        print("没有找到模型文件 %s，本次只入库不打分" % args.model)
    print("建索引（已存在会返回 400，可忽略）：" + http("PUT", es + "/" + INDEX, json.dumps(MAPPING))[:90])

    n = 0
    for line in sys.stdin:
        doc = parse(line)
        if doc is None:
            continue
        if model is not None:
            p = score(doc, model)
            doc["p_blast"] = round(p, 4)
            doc["pred_label"] = "blast" if p >= 0.5 else "earthquake"
        doc.pop("_sod")
        resp = http("PUT", "%s/%s/_doc/%s" % (es, INDEX, doc["event_id"]), json.dumps(doc))
        n += 1
        print("%d  %s  M%s  %s  %s  p_blast=%s  -> %s" % (
            n, doc["event_id"], doc["mag"], doc["event_type"], doc["place"],
            doc.get("p_blast"), "ok" if '"result"' in resp else resp[:80]))
        sys.stdout.flush()


if __name__ == "__main__":
    main()
