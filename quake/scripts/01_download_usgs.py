# -*- coding: utf-8 -*-
"""
01_download_usgs.py —— 分段下载 USGS（ANSS ComCat）地震目录，并转成干净的 TSV。

设计要点
  1. 接口单次查询最多返回 20000 条，所以按"自然月"切分；某个月超过阈值时，
     再把时间窗对半递归切分，直到每个窗口都低于阈值。
  2. 每个时间窗先调 count 接口拿到条数，再调 query 接口取数，两者对不上会报警，
     这是"数据获取"环节的第一道勾稽。
  3. 在整秒边界请求至下一窗起点，然后用左闭右开规则过滤，保留末秒的小数时间。
  4. 原始 CSV 的 place 字段带逗号和引号，直接交给 Hive 按逗号切会错位，
     所以在采集端就解析好，输出为制表符分隔、无表头、缺失值写 \\N 的 TSV。
  5. 时间在这里就换算成 UTC 纪元秒（ts）和 UTC 日期（utc_date），
     后面 Hive / Spark 全部用整数运算，不依赖任何组件的时区设置。
  6. 每个月先写 .part 临时文件，成功后再改名，脚本中断后重跑会自动跳过已完成的月份。

用法
  # 先看每年有多少条（只调 count 接口，几十秒）
  python3 01_download_usgs.py --count-only --start 2000-01 --end 2026-12
  # 正式下载（默认全球、全部震级、全部事件类型）
  python3 01_download_usgs.py --start 2000-01 --end 2026-12 --out /data/quake/raw
  # 只要某个矩形区域（minlat,maxlat,minlon,maxlon），例如美国本土
  python3 01_download_usgs.py --start 2000-01 --end 2026-12 --bbox 24,50,-125,-66

说明：--end 是"不包含"的月份，--end 2026-12 表示下载到 2026-11-30 为止。
"""
from __future__ import print_function, division

import argparse
import calendar
import csv
import io
import os
import sys
import time

from urllib.request import urlopen, Request
from urllib.parse import urlencode, urlparse, parse_qs   # noqa: F401
from urllib.error import HTTPError, URLError

API = "https://earthquake.usgs.gov/fdsnws/event/1/"
HARD_LIMIT = 20000          # 接口硬上限
NULL = "\\N"                # Hive 文本表默认的空值写法

# 输出列（共 24 列）：顺序必须与 sql/01_ods.sql 的建表语句一致
OUT_COLS = [
    "event_id", "time_utc", "ts", "utc_date", "latitude", "longitude", "depth",
    "mag", "mag_type", "nst", "gap", "dmin", "rms", "net", "updated_utc",
    "place", "event_type", "horizontal_error", "depth_error", "mag_error",
    "mag_nst", "status", "location_source", "mag_source",
]
# USGS CSV 表头 -> 输出列
SRC_MAP = {
    "id": "event_id", "time": "time_utc", "latitude": "latitude",
    "longitude": "longitude", "depth": "depth", "mag": "mag", "magType": "mag_type",
    "nst": "nst", "gap": "gap", "dmin": "dmin", "rms": "rms", "net": "net",
    "updated": "updated_utc", "place": "place", "type": "event_type",
    "horizontalError": "horizontal_error", "depthError": "depth_error",
    "magError": "mag_error", "magNst": "mag_nst", "status": "status",
    "locationSource": "location_source", "magSource": "mag_source",
}


# ---------------------------------------------------------------- 时间工具
def ms_to_iso(ms):
    """纪元毫秒 -> 接口接受的 ISO8601（UTC，带毫秒）"""
    sec, milli = divmod(int(ms), 1000)
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(sec)) + ".%03d" % milli


def iso_to_ts(s):
    """'2024-01-01T12:34:56.789Z' -> UTC 纪元秒（整数）。解析失败返回 None。"""
    if not s:
        return None
    main = s.strip().rstrip("Z").split(".")[0]
    try:
        return calendar.timegm(time.strptime(main, "%Y-%m-%dT%H:%M:%S"))
    except ValueError:
        return None


def month_start_ms(year, month):
    return calendar.timegm((year, month, 1, 0, 0, 0)) * 1000


def iter_months(start_ym, end_ym):
    """生成 [start, end) 之间的 (year, month)"""
    y, m = start_ym
    while (y, m) < end_ym:
        yield y, m
        m += 1
        if m == 13:
            y, m = y + 1, 1


def parse_ym(s):
    y, m = s.split("-")[:2]
    return int(y), int(m)


# ---------------------------------------------------------------- HTTP
def http_get(url, retries=6, timeout=180):
    """带重试的 GET。返回文本；HTTP 204（无内容）返回空串。"""
    last = None
    for i in range(retries):
        try:
            req = Request(url, headers={"User-Agent": "comcat-analysis/1.0"})
            resp = urlopen(req, timeout=timeout)
            code = resp.getcode()
            data = resp.read()
            if code == 204:
                return ""
            return data.decode("utf-8", "replace")
        except HTTPError as e:
            if e.code == 204:
                return ""
            if e.code == 400:          # 参数错误或超过 20000 条：重试没有意义
                raise
            last = e
        except (URLError, IOError, OSError) as e:
            last = e
        wait = min(120, 5 * (2 ** i))
        print("    请求失败（%s），%d 秒后第 %d 次重试" % (last, wait, i + 1), file=sys.stderr)
        time.sleep(wait)
    raise RuntimeError("多次重试仍失败：%s  url=%s" % (last, url))


def build_params(start_ms, end_ms, extra):
    p = {"starttime": ms_to_iso(start_ms), "endtime": ms_to_iso(end_ms)}
    p.update(extra)
    return p


def count_events(start_ms, end_ms, extra):
    p = build_params(start_ms, end_ms, extra)
    p["format"] = "text"
    txt = http_get(API + "count?" + urlencode(sorted(p.items())))
    return int(txt.strip() or 0)


def fetch_csv(start_ms, end_ms, extra, offset=1):
    p = build_params(start_ms, end_ms, extra)
    p.update({"format": "csv", "orderby": "time-asc",
              "limit": HARD_LIMIT, "offset": offset})
    return http_get(API + "query?" + urlencode(sorted(p.items())))


# ---------------------------------------------------------------- CSV -> TSV
def clean(v):
    """去掉会破坏行/列结构的字符；空值统一成 \\N"""
    if v is None:
        return NULL
    v = v.replace("\t", " ").replace("\r", " ").replace("\n", " ").strip()
    return v if v != "" else NULL


def csv_to_rows(text):
    """把接口返回的 CSV 文本解析成 TSV 行列表"""
    rows = []
    if not text.strip():
        return rows
    reader = csv.DictReader(io.StringIO(text))
    for rec in reader:
        out = dict((c, NULL) for c in OUT_COLS)
        for src, dst in SRC_MAP.items():
            out[dst] = clean(rec.get(src))
        ts = iso_to_ts(rec.get("time"))
        if ts is None or out["event_id"] == NULL:
            continue                     # 没有时间或事件号的行无法使用
        out["ts"] = str(ts)
        out["utc_date"] = time.strftime("%Y-%m-%d", time.gmtime(ts))
        rows.append("\t".join(out[c] for c in OUT_COLS))
    return rows


# ---------------------------------------------------------------- 递归下载
def download_window(start_ms, end_ms, extra, fout, stat, safe, sleep, depth=0):
    """用相邻的整秒作接口边界，保留左闭右开区间，避免丢失月末的小数秒。"""
    stop = end_ms + 1
    assert start_ms % 1000 == stop % 1000 == 0
    n = count_events(start_ms, stop, extra)
    time.sleep(sleep)
    if n > safe and stop - start_ms >= 2000:
        mid = ((start_ms + stop) // 2000) * 1000
        left, _ = download_window(start_ms, mid-1, extra, fout, stat, safe, sleep, depth+1)
        right, excluded = download_window(mid, end_ms, extra, fout, stat, safe, sleep, depth+1)
        kept = left + right
    else:
        kept = excluded = 0
        for offset in range(1, n+1, HARD_LIMIT):
            batch = csv_to_rows(fetch_csv(start_ms, stop, extra, offset))
            stat["requests"] += 1
            time.sleep(sleep)
            for row in batch:
                ts = int(row.split("\t", 3)[2]) * 1000
                if start_ms <= ts < stop:
                    fout.write(row + "\n")
                    kept += 1
                else:
                    excluded += 1
        stat["rows"] += kept
    if kept + excluded != n:
        stat["mismatch"] += 1
        raise ValueError((ms_to_iso(start_ms), ms_to_iso(stop), n, kept, excluded))
    if depth == 0:
        stat["api_count"] += n - excluded
    return kept, excluded


def main():
    ap = argparse.ArgumentParser(description="分段下载 USGS 地震目录")
    ap.add_argument("--start", default="2000-01", help="起始月份（含），如 2000-01")
    ap.add_argument("--end", default="2026-12", help="结束月份（不含），如 2026-12")
    ap.add_argument("--out", default="/data/quake/raw", help="输出目录")
    ap.add_argument("--bbox", default="", help="minlat,maxlat,minlon,maxlon；不填为全球")
    ap.add_argument("--minmag", default="", help="最小震级；不填为全部")
    ap.add_argument("--safe", type=int, default=18000, help="超过该条数就切分时间窗")
    ap.add_argument("--sleep", type=float, default=1.0, help="两次请求之间的间隔（秒）")
    ap.add_argument("--force", action="store_true", help="已存在的月份也重新下载")
    ap.add_argument("--count-only", action="store_true", help="只统计每年条数，不下载")
    args = ap.parse_args()

    extra = {}
    if args.bbox:
        a, b, c, d = [x.strip() for x in args.bbox.split(",")]
        extra.update({"minlatitude": a, "maxlatitude": b,
                      "minlongitude": c, "maxlongitude": d})
    if args.minmag:
        extra["minmagnitude"] = args.minmag
    start_ym, end_ym = parse_ym(args.start), parse_ym(args.end)

    if args.count_only:
        total = 0
        print("年份\t条数")
        y = start_ym[0]
        while (y, 1) < end_ym:
            s = max(month_start_ms(y, 1), month_start_ms(*start_ym))
            e = min(month_start_ms(y + 1, 1), month_start_ms(*end_ym)) - 1
            n = count_events(s, e + 1, extra) - count_events(e + 1, e + 1, extra)
            time.sleep(args.sleep)
            print("%d\t%d" % (y, n))
            total += n
            y += 1
        print("合计\t%d" % total)
        return

    if not os.path.isdir(args.out):
        os.makedirs(args.out)
    manifest = os.path.join(args.out, "_manifest.csv")
    new_manifest = not os.path.exists(manifest)
    mf = io.open(manifest, "a", encoding="utf-8")
    if new_manifest:
        mf.write(u"month,api_count,rows_written,requests,mismatch_windows,seconds\n")

    grand = 0
    for y, m in iter_months(start_ym, end_ym):
        name = "usgs_%04d%02d.tsv" % (y, m)
        final = os.path.join(args.out, name)
        if os.path.exists(final) and not args.force:
            print("跳过 %s（已存在）" % name)
            continue
        ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
        s_ms, e_ms = month_start_ms(y, m), month_start_ms(ny, nm) - 1
        stat = {"api_count": 0, "rows": 0, "requests": 0, "mismatch": 0}
        t0 = time.time()
        part = final + ".part"
        with io.open(part, "w", encoding="utf-8", newline="\n") as fout:
            download_window(s_ms, e_ms, extra, fout, stat, args.safe, args.sleep)
        os.rename(part, final)
        sec = time.time() - t0
        mf.write(u"%04d-%02d,%d,%d,%d,%d,%.1f\n" % (
            y, m, stat["api_count"], stat["rows"], stat["requests"], stat["mismatch"], sec))
        mf.flush()
        grand += stat["rows"]
        print("%s  接口计数=%d  写出=%d  请求数=%d  用时=%.0fs" % (
            name, stat["api_count"], stat["rows"], stat["requests"], sec))
    mf.close()
    print("本次共写出 %d 行。逐月明细见 %s" % (grand, manifest))


if __name__ == "__main__":
    main()
