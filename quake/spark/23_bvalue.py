# -*- coding: utf-8 -*-
"""
23_bvalue.py —— 爆破污染对古登堡-里克特 b 值的影响

对同一批事件构造三份目录（有折外预测表时只用有预测的事件，保证三份目录可比；
建模实验还没跑时用全部建模样本，只算前两份）：
  contaminated  地震 + 爆破，相当于"没人做过区分"的目录
  labeled_eq    只保留人工标为地震的事件，作为参照的"干净目录"
  model_clean   去掉模型折外预测 p_blast >= 0.5 的事件，即"模型清洗后的目录"

对每份目录分别估计
  Mc  完整性震级，最大曲率法：非累积频度最大的震级档 + 0.2
  b   Aki-Utsu 最大似然估计：b = log10(e) / (mean(M) - (Mc - dM/2))，dM = 0.1
  sigma_b  Shi & Bolt (1982)：2.30 * b^2 * sqrt( sum((Mi - mean)^2) / (n(n-1)) )
另外再用 labeled_eq 的 Mc 统一计算一次 b（b_at_ref_mc），把"Mc 被带偏"和"b 被带偏"分开看。

输出 Hive：quake.ads_bvalue（结果表）、quake.ads_fmd（频度-震级分布，画图用）
用法  spark-submit 23_bvalue.py --top-nets 6
"""
from __future__ import print_function, division

import argparse
import math

from pyspark.sql import SparkSession, functions as F

DB = "quake"
DM = 0.1
MIN_N = 50           # Mc 以上少于 50 个事件就不估计
VARIANTS = ["contaminated", "labeled_eq", "model_clean"]


def mc_max_curvature(bins):
    """bins: {震级档索引(震级*10): 频数}。返回 Mc（震级）。"""
    if not bins:
        return None
    mode = max(bins.items(), key=lambda kv: (kv[1], -kv[0]))[0]
    return round(mode / 10.0 + 0.2, 1)


def b_aki_utsu(bins, mc):
    """返回 (n, b, sigma_b, a)。样本不足返回 (n, None, None, None)。"""
    if mc is None:
        return 0, None, None, None
    k0 = int(round(mc * 10))
    sel = [(k / 10.0, c) for k, c in bins.items() if k >= k0]
    n = sum(c for _, c in sel)
    if n < MIN_N:
        return n, None, None, None
    mean = sum(m * c for m, c in sel) / float(n)
    denom = mean - (mc - DM / 2.0)
    if denom <= 0:
        return n, None, None, None
    b = math.log10(math.e) / denom
    var = sum(c * (m - mean) ** 2 for m, c in sel) / float(n * (n - 1))
    sigma = 2.30 * b * b * math.sqrt(var)
    a = math.log10(n) + b * mc
    return n, b, sigma, a


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--top-nets", type=int, default=6, help="单独分析样本量最大的前几个台网")
    ap.add_argument("--threshold", type=float, default=0.5, help="模型清洗用的概率阈值")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("quake_bvalue")
             .config("spark.sql.ansi.enabled", "false")
             .enableHiveSupport().getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    s = spark.table(DB + ".ml_event_sample").select("event_id", "net", "mag", "label")
    n_sample = s.count()
    has_oof = "ml_oof_prediction" in [t.name for t in spark.catalog.listTables(DB)]
    if has_oof:
        # 三份目录必须基于同一批事件才可比，所以只保留有折外预测的事件
        o = spark.table(DB + ".ml_oof_prediction").select("event_id", "p_blast")
        d = s.join(o, "event_id", "inner")
    else:
        # 建模实验还没跑：先只算 contaminated 和 labeled_eq 两份目录
        print("提示：还没有折外预测表，本次只计算 contaminated 与 labeled_eq，model_clean 留空")
        d = s.withColumn("p_blast", F.lit(None).cast("double"))
    d = (d.filter("mag is not null")
         .withColumn("mbin", F.expr("cast(round(mag * 10) as int)")).cache())
    n_joined = d.count()
    print("建模样本 %d 条，本次参与 b 值计算的 %d 条（%.1f%%）"
          % (n_sample, n_joined, 100.0 * n_joined / max(n_sample, 1)))
    if has_oof and n_joined < n_sample * 0.9:
        print("提醒：折外预测覆盖不全，说明 21_ml_experiments.py 没有跑满 5 折，正式结果请跑满后再算")

    agg = (d.groupBy("net", "mbin").agg(
        F.count(F.lit(1)).alias("c_all"),
        F.sum(F.when(F.col("label") == 0, 1).otherwise(0)).alias("c_eq"),
        F.sum(F.when(F.col("p_blast") < args.threshold, 1).otherwise(0)).alias("c_clean"),
    ).collect())

    data = {}                      # (net, variant) -> {mbin: cnt}
    net_size = {}
    for r in agg:
        vals = {"contaminated": r["c_all"], "labeled_eq": r["c_eq"], "model_clean": r["c_clean"]}
        net_size[r["net"]] = net_size.get(r["net"], 0) + r["c_all"]
        for v in VARIANTS:
            for key in ((r["net"], v), ("ALL", v)):
                b = data.setdefault(key, {})
                b[r["mbin"]] = b.get(r["mbin"], 0) + int(vals[v])
    nets = ["ALL"] + [n for n, _ in sorted(net_size.items(), key=lambda kv: -kv[1])[:args.top_nets]]

    res_rows, fmd_rows = [], []
    for net in nets:
        ref_mc = mc_max_curvature(dict((k, c) for k, c in data.get((net, "labeled_eq"), {}).items() if c > 0))
        for v in VARIANTS:
            bins = dict((k, c) for k, c in data.get((net, v), {}).items() if c > 0)
            total = sum(bins.values())
            if total == 0:                       # 该目录没有数据（例如还没有模型预测），跳过
                continue
            mc = mc_max_curvature(bins)
            n1, b1, s1, a1 = b_aki_utsu(bins, mc)
            n2, b2, s2, _ = b_aki_utsu(bins, ref_mc)
            r4 = lambda x: None if x is None else round(x, 4)
            res_rows.append((net, v, int(total), mc, int(n1), r4(b1), r4(s1), r4(a1),
                             ref_mc, int(n2), r4(b2), r4(s2)))
            cum = 0
            for k in sorted(bins, reverse=True):          # 从大震级往小累加，得到 N(>=M)
                cum += bins[k]
                fmd_rows.append((net, v, k / 10.0, int(bins[k]), int(cum)))

    spark.sql("DROP TABLE IF EXISTS {db}.ads_bvalue".format(db=DB))
    spark.sql("""CREATE TABLE {db}.ads_bvalue (
                   net STRING, variant STRING, n_events BIGINT, mc DOUBLE, n_above_mc BIGINT,
                   b_value DOUBLE, b_sigma DOUBLE, a_value DOUBLE,
                   ref_mc DOUBLE, n_above_ref_mc BIGINT, b_at_ref_mc DOUBLE, b_sigma_at_ref_mc DOUBLE)
                 ROW FORMAT DELIMITED FIELDS TERMINATED BY '\\t' STORED AS TEXTFILE""".format(db=DB))
    spark.createDataFrame(res_rows, "net string, variant string, n_events long, mc double, "
                          "n_above_mc long, b_value double, b_sigma double, a_value double, "
                          "ref_mc double, n_above_ref_mc long, b_at_ref_mc double, "
                          "b_sigma_at_ref_mc double") \
        .write.insertInto(DB + ".ads_bvalue", overwrite=True)

    spark.sql("DROP TABLE IF EXISTS {db}.ads_fmd".format(db=DB))
    spark.sql("""CREATE TABLE {db}.ads_fmd (
                   net STRING, variant STRING, mag_bin DOUBLE, cnt BIGINT, cum_cnt BIGINT)
                 ROW FORMAT DELIMITED FIELDS TERMINATED BY '\\t' STORED AS TEXTFILE""".format(db=DB))
    spark.createDataFrame(fmd_rows, "net string, variant string, mag_bin double, cnt long, cum_cnt long") \
        .write.insertInto(DB + ".ads_fmd", overwrite=True)

    print("b 值结果（b_value 用各自的 Mc，b_at_ref_mc 统一用 labeled_eq 的 Mc）：")
    spark.table(DB + ".ads_bvalue").orderBy("net", "variant").show(100, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
