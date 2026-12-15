# -*- coding: utf-8 -*-
"""
rt_poller.py —— 实时采集：轮询 USGS 实时 GeoJSON 数据源，把新事件追加写到本地日志文件

这个文件再由 Flume（taildir）采进 Kafka，所以本脚本只负责"把网络上的事件变成文件里的一行"。
输出的每一行与批量下载的 TSV 完全同构（24 列），下游可以共用同一套解析逻辑。

去重：用 "事件号 -> updated 时间" 记住已经写过的事件；事件被台网修订（updated 变化）时会再写一次，
      下游按事件号覆盖即可（ES 用事件号做 _id，天然幂等）。

用法
  python3 rt_poller.py                                   # 每 60 秒拉一次最近 1 小时的事件
  python3 rt_poller.py --feed all_day --interval 120     # 换成最近 1 天的数据源
  python3 rt_poller.py --replay /data/quake/raw/usgs_202611.tsv --rate 5
        # 回放模式：没有外网时，把一份已下载的 TSV 按每秒 5 行的速度"演"成实时流
"""
from __future__ import print_function, division

import argparse
import io
import json
import os
import sys
import time

from urllib.request import Request, urlopen

FEED = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/%s.geojson"
NULL = "\\N"


def iso(ms):
    sec, milli = divmod(int(ms), 1000)
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(sec)) + ".%03dZ" % milli


def s(v):
    if v is None:
        return NULL
    v = str(v).replace("\t", " ").replace("\r", " ").replace("\n", " ").strip()
    return v if v else NULL


def feature_to_row(ft):
    p = ft.get("properties") or {}
    g = (ft.get("geometry") or {}).get("coordinates") or [None, None, None]
    t_ms = p.get("time")
    if ft.get("id") is None or t_ms is None or g[0] is None or g[1] is None:
        return None
    ts = int(t_ms) // 1000
    row = [
        ft["id"], iso(t_ms), ts, time.strftime("%Y-%m-%d", time.gmtime(ts)),
        g[1], g[0], g[2], p.get("mag"), p.get("magType"),
        p.get("nst"), p.get("gap"), p.get("dmin"), p.get("rms"), p.get("net"),
        iso(p["updated"]) if p.get("updated") else None,
        p.get("place"), p.get("type"),
        None, None, None, None,                      # 实时摘要里没有误差类字段
        p.get("status"), p.get("net"), p.get("net"),
    ]
    return "\t".join(s(v) for v in row)


def load_state(path):
    if os.path.exists(path):
        try:
            with io.open(path, encoding="utf-8") as f:
                return json.load(f)
        except ValueError:
            pass
    return {}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--feed", default="all_hour", help="all_hour / all_day / all_week")
    ap.add_argument("--interval", type=int, default=60, help="轮询间隔（秒）")
    ap.add_argument("--out", default="/data/quake/realtime/rt_events.log")
    ap.add_argument("--state", default="/data/quake/realtime/_seen.json")
    ap.add_argument("--once", action="store_true", help="只拉一次就退出（调试用）")
    ap.add_argument("--replay", default="", help="回放一份 TSV，代替访问外网")
    ap.add_argument("--rate", type=float, default=5.0, help="回放速度：每秒几行")
    args = ap.parse_args()

    d = os.path.dirname(args.out)
    if d and not os.path.isdir(d):
        os.makedirs(d)

    if args.replay:                                   # ---------- 回放模式 ----------
        n = 0
        with io.open(args.replay, encoding="utf-8") as fin, \
                io.open(args.out, "a", encoding="utf-8", newline="\n") as fout:
            for line in fin:
                fout.write(line if line.endswith("\n") else line + "\n")
                fout.flush()
                n += 1
                if n % 50 == 0:
                    print("已回放 %d 行" % n)
                time.sleep(1.0 / args.rate)
        print("回放结束，共 %d 行" % n)
        return

    seen = load_state(args.state)                     # ---------- 实时模式 ----------
    url = FEED % args.feed
    while True:
        try:
            req = Request(url, headers={"User-Agent": "comcat-analysis/1.0"})
            data = json.loads(urlopen(req, timeout=60).read().decode("utf-8"))
            new = 0
            with io.open(args.out, "a", encoding="utf-8", newline="\n") as fout:
                for ft in data.get("features", []):
                    upd = str((ft.get("properties") or {}).get("updated"))
                    if seen.get(ft.get("id")) == upd:
                        continue
                    row = feature_to_row(ft)
                    if row is None:
                        continue
                    fout.write(row + "\n")
                    seen[ft["id"]] = upd
                    new += 1
            if len(seen) > 50000:                     # 状态文件别无限长大
                seen = dict(list(seen.items())[-20000:])
            with io.open(args.state, "w", encoding="utf-8") as f:
                f.write(json.dumps(seen))
            print("%s  数据源返回 %d 条，新写入 %d 条" % (
                time.strftime("%Y-%m-%d %H:%M:%S"), len(data.get("features", [])), new))
        except Exception as e:                        # 网络抖动不退出，下一轮再试
            print("本轮失败：%s" % e, file=sys.stderr)
        sys.stdout.flush()
        if args.once:
            break
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
