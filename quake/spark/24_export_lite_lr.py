# -*- coding: utf-8 -*-
"""
24_export_lite_lr.py —— 训练一个"轻量逻辑回归"并把参数导出成 JSON，供实时打分使用

为什么另做一个轻量模型
  实时链路上的消费程序是纯 Python（不启动 Spark），而 GBT 模型离不开 Spark。
  逻辑回归只需要"系数 + 截距"就能在任何地方复现，适合做在线打分。
  实时数据源里没有定位误差等字段，所以只用 6 个一定拿得到的特征。

导出的 JSON 内容：特征顺序、缺失值填补用的中位数、系数、截距、负采样校正系数 beta，
以及这个轻量模型在一个空间留出折上的 ROC-AUC 和 PR-AUC（报告里要交代它比主模型差多少）
用法  spark-submit 24_export_lite_lr.py --out /root/quake/rt/lite_lr.json
"""
from __future__ import print_function, division

import argparse
import io
import json

from pyspark.sql import SparkSession, functions as F
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator

DB = "quake"
LITE_FEATS = ["hour_sin", "hour_cos", "is_daytime", "is_weekend", "depth", "mag"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="/root/quake/rt/lite_lr.json")
    ap.add_argument("--neg-ratio", type=int, default=5)
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("quake_lite_lr")
             .config("spark.sql.ansi.enabled", "false")
             .enableHiveSupport().getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    base = spark.table(DB + ".ml_event_sample").withColumn("label", F.col("label").cast("double"))
    def fit_inputs(frame):
        medians = {c: float(frame.approxQuantile(c, [0.5], 0.001)[0])
                   for c in ("depth", "mag")}
        n_pos = frame.filter("label = 1").count()
        n_neg = frame.filter("label = 0").count()
        beta = min(1.0, args.neg_ratio * n_pos / float(max(n_neg, 1)))
        clean = frame.fillna(medians)
        train = clean.filter("label = 1").union(clean.filter("label = 0").sample(False, beta, 42))
        return train, medians, beta

    asm = VectorAssembler(inputCols=LITE_FEATS, outputCol="features")
    lr = LogisticRegression(featuresCol="features", labelCol="label", maxIter=100, regParam=0.0)

    # 第一步：留出空间折 0 做评估（与 21_ml_experiments.py 相同的分块规则），得到轻量模型的真实水平
    base = base.withColumn("sfold", F.expr("cast(pmod(7 * blat2 + 13 * blon2, 5) as int)"))
    tr, med, _ = fit_inputs(base.filter("sfold <> 0"))
    holdout = base.filter("sfold = 0").fillna(med)
    pred = lr.fit(asm.transform(tr)).transform(asm.transform(holdout))
    auc_roc = float(BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(pred))
    auc_pr = float(BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR").evaluate(pred))
    print("轻量模型在空间留出折上的 ROC-AUC=%.4f  PR-AUC=%.4f" % (auc_roc, auc_pr))

    # 第二步：用全部样本重新训练，导出参数
    train, medians, neg_frac = fit_inputs(base)
    model = lr.fit(asm.transform(train))
    # Spark 的 LR 内部做了标准化，但返回的系数已经换算回原始量纲，可以直接用于原始特征
    out = {
        "features": LITE_FEATS,
        "impute": medians,
        "coef": [float(x) for x in model.coefficients.toArray()],
        "intercept": float(model.intercept),
        "beta": neg_frac,
        "train_rows": train.count(),
        "holdout_auc_roc": round(auc_roc, 4),
        "holdout_auc_pr": round(auc_pr, 4),
        "note": "p = sigmoid(intercept + sum(coef*x)); p_cal = beta*p/(beta*p+1-p)",
    }
    with io.open(args.out, "w", encoding="utf-8") as f:
        f.write(json.dumps(out, indent=2))
    print("已导出 " + args.out)
    print(json.dumps(out, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
