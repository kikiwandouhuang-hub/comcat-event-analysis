# -*- coding: utf-8 -*-
"""
22_ml_final.py —— 训练最终模型、输出特征重要性、给"未进入建模样本"的事件打分

为什么最终模型只用 TS 特征（不含位置）
  在未见网格中，训练折无法提供该网格的标签比例。
  最终模型要拿去给其他台网、未复核事件和实时数据打分，所以只用可迁移的特征。

输出
  HDFS  /quake/model/blast_<model>_ts     训练好的 PipelineModel
  Hive  quake.ads_feature_importance      特征重要性
  Hive  quake.ads_suspect_blast           目录里标为地震、但模型判为高概率爆破的事件（疑似漏标）

用法  spark-submit 22_ml_final.py --model gbt
"""
from __future__ import print_function, division

import argparse

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType
from pyspark.ml import Pipeline
from pyspark.ml.functions import vector_to_array
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.ml.classification import (GBTClassifier, LogisticRegression,
                                       RandomForestClassifier)

DB = "quake"
FEATS_T = ["hour_sin", "hour_cos", "is_daytime", "is_weekend"]
FEATS_S = ["depth", "mag", "nst", "gap", "dmin", "rms", "horizontal_error",
           "depth_error", "mag_nst", "mt_ml", "mt_md", "mt_mc"]
FEATS = FEATS_T + FEATS_S
IMPUTE_COLS = ["depth", "mag", "nst", "gap", "dmin", "rms",
               "horizontal_error", "depth_error", "mag_nst"]


def make_classifier(name):
    if name == "lr":
        return LogisticRegression(featuresCol="features", labelCol="label", maxIter=50, regParam=0.001)
    if name == "rf":
        return RandomForestClassifier(featuresCol="features", labelCol="label", numTrees=50,
                                      maxDepth=8, subsamplingRate=0.8, seed=42)
    return GBTClassifier(featuresCol="features", labelCol="label", maxIter=30, maxDepth=5,
                         stepSize=0.1, subsamplingRate=0.8, seed=42)


def features_from_dwd(df):
    """与 sql/05_ml_sample.sql 完全相同的特征口径，用于给 DWD 里的任意事件打分"""
    return (df
            .withColumn("hour_sin", F.expr("sin(2 * pi() * local_sod / 86400)"))
            .withColumn("hour_cos", F.expr("cos(2 * pi() * local_sod / 86400)"))
            .withColumn("is_daytime", F.col("is_daytime").cast("double"))
            .withColumn("is_weekend", F.col("is_weekend").cast("double"))
            .withColumn("nst", F.col("nst").cast("double"))
            .withColumn("mag_nst", F.col("mag_nst").cast("double"))
            .withColumn("mt_ml", F.expr("cast(if(mag_type = 'ml', 1, 0) as double)"))
            .withColumn("mt_md", F.expr("cast(if(mag_type = 'md', 1, 0) as double)"))
            .withColumn("mt_mc", F.expr("cast(if(mag_type in ('mc', 'mh'), 1, 0) as double)")))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", default="gbt", choices=["lr", "rf", "gbt"])
    ap.add_argument("--neg-ratio", type=int, default=5)
    ap.add_argument("--max-pos", type=int, default=100000)
    ap.add_argument("--model-dir", default="/quake/model")
    ap.add_argument("--suspect-threshold", type=float, default=0.9)
    ap.add_argument("--suspect-limit", type=int, default=50000)
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("quake_ml_final")
             .config("spark.sql.ansi.enabled", "false")
             .enableHiveSupport().getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    base = spark.table(DB + ".ml_event_sample").withColumn("label", F.col("label").cast("double"))
    n_pos = base.filter("label = 1").count()
    n_neg = base.filter("label = 0").count()
    pos_frac = min(1.0, float(args.max_pos) / max(n_pos, 1))
    neg_frac = min(1.0, args.neg_ratio * n_pos * pos_frac / max(n_neg, 1))
    beta = neg_frac / pos_frac
    pos, neg = base.filter("label = 1"), base.filter("label = 0")
    if pos_frac < 1.0:
        pos = pos.sample(False, pos_frac, 42)
    if neg_frac < 1.0:
        neg = neg.sample(False, neg_frac, 42)
    train = pos.union(neg).cache()
    print("最终模型训练集 %d 行（正样本保留 %.3f，负样本保留 %.4f，beta=%.5f）"
          % (train.count(), pos_frac, neg_frac, beta))

    in_cols = [c + "_imp" if c in IMPUTE_COLS else c for c in FEATS]
    pipe = Pipeline(stages=[
        Imputer(strategy="median", inputCols=IMPUTE_COLS,
                outputCols=[c + "_imp" for c in IMPUTE_COLS]),
        VectorAssembler(inputCols=in_cols, outputCol="features"),
        make_classifier(args.model),
    ])
    fitted = pipe.fit(train)
    path = "%s/blast_%s_ts" % (args.model_dir.rstrip("/"), args.model)
    fitted.write().overwrite().save(path)
    print("模型已保存到 " + path)

    # ---------------- 特征重要性 ----------------
    clf = fitted.stages[-1]
    if hasattr(clf, "featureImportances"):
        imp = [float(x) for x in clf.featureImportances.toArray()]
        kind = "tree_importance"
    else:                                   # 逻辑回归：用系数绝对值代替（各特征量纲不同，仅供参考）
        imp = [abs(float(x)) for x in clf.coefficients.toArray()]
        kind = "abs_coefficient"
    ranked = sorted(zip(FEATS, imp), key=lambda x: -x[1])
    rows = [(args.model, kind, f, v, i + 1) for i, (f, v) in enumerate(ranked)]
    spark.sql("DROP TABLE IF EXISTS {db}.ads_feature_importance".format(db=DB))
    spark.sql("""CREATE TABLE {db}.ads_feature_importance (
                   model STRING, kind STRING, feature STRING, importance DOUBLE, rk INT)
                 ROW FORMAT DELIMITED FIELDS TERMINATED BY '\\t' STORED AS TEXTFILE""".format(db=DB))
    spark.createDataFrame(rows, "model string, kind string, feature string, importance double, rk int") \
        .write.insertInto(DB + ".ads_feature_importance", overwrite=True)
    print("特征重要性：")
    for f, v in ranked:
        print("  %-18s %.4f" % (f, v))

    # ---------------- 给未进入建模样本的"地震"打分 ----------------
    # 候选 = DWD 中标为 earthquake，且（未经人工复核，或来自不标注爆破的台网）
    sample_ids = spark.table(DB + ".ml_event_sample").select("event_id")
    cand = (spark.table(DB + ".dwd_quake_event").filter("type_group = 'earthquake'")
            .join(sample_ids, "event_id", "left_anti"))
    scored = fitted.transform(features_from_dwd(cand)).withColumn("p", vector_to_array("probability")[1])
    scored = scored.withColumn("p_blast", F.lit(beta) * F.col("p")
                               / (F.lit(beta) * F.col("p") + 1.0 - F.col("p")))
    suspect = (scored.filter(F.col("p_blast") >= args.suspect_threshold)
               .select("event_id", "ts", "utc_date", "latitude", "longitude", "depth", "mag",
                       "net", "status", "local_hour", F.round("p_blast", 4).alias("p_blast"))
               .orderBy(F.col("p_blast").desc()).limit(args.suspect_limit))
    spark.sql("DROP TABLE IF EXISTS {db}.ads_suspect_blast".format(db=DB))
    spark.sql("""CREATE TABLE {db}.ads_suspect_blast (
                   event_id STRING, ts BIGINT, utc_date STRING, latitude DOUBLE, longitude DOUBLE,
                   depth DOUBLE, mag DOUBLE, net STRING, status STRING, local_hour INT, p_blast DOUBLE)
                 ROW FORMAT DELIMITED FIELDS TERMINATED BY '\\t' STORED AS TEXTFILE""".format(db=DB))
    suspect.write.insertInto(DB + ".ads_suspect_blast", overwrite=True)
    n_cand = cand.count()
    n_sus = spark.table(DB + ".ads_suspect_blast").count()
    print("候选事件 %d 条，其中 p_blast >= %.2f 的疑似爆破 %d 条（表内最多保留 %d 条）"
          % (n_cand, args.suspect_threshold, n_sus, args.suspect_limit))
    spark.table(DB + ".ads_suspect_blast").groupBy("net").count().orderBy(F.col("count").desc()).show(20)
    spark.stop()


if __name__ == "__main__":
    main()
