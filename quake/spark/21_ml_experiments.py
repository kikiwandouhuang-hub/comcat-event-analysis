# -*- coding: utf-8 -*-
"""
21_ml_experiments.py —— 爆破识别的三组对照实验（Spark MLlib）

实验 A 空间泄漏：LR / RF / GBT × 特征集 {TS, TSL} × 切分 {random, spatial}
实验 B 特征消融：主模型 × 特征集 {T, TS, TSL}，空间分块切分
实验 C 类别不平衡：主模型 × TS × 负采样比例 {1, 5, 10, 不采样}，空间分块切分

关键设计
  1. 两种切分都做 K 折：random 按事件号哈希分折；spatial 按 2 度空间分块分折，
     同一分块里的事件要么全在训练集、要么全在测试集。
  2. cell_blast_rate（0.1 度网格的历史爆破占比）只用训练折计算；
     训练集内部用"留一法"扣掉样本自己的标签，测试集里训练时没见过的网格用先验补。
  3. 负采样只作用于训练集，测试集保持真实正负比例。
  4. 缺失值用训练折的中位数填补（Imputer 放在 Pipeline 里，随训练折一起 fit）。
  5. 训练集负采样会抬高预测概率，阈值类指标用校正后的概率
     p_cal = beta*p / (beta*p + 1 - p)，beta 为负样本保留比例。

输出（Hive）
  quake.ads_model_metrics   每折一行的明细
  quake.ads_model_summary   按配置汇总的均值与标准差
  quake.ml_oof_prediction   主模型 + TS + spatial 的折外预测（23_bvalue.py 要用）

用法
  spark-submit 21_ml_experiments.py --quick            # 先冒烟：1 折、小模型，几分钟
  spark-submit 21_ml_experiments.py --exp all          # 正式跑，建议 nohup 放后台
  spark-submit 21_ml_experiments.py --exp C --folds 3  # 只补跑某一组
"""
from __future__ import print_function, division

import argparse
import time
import csv

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)
from pyspark.ml import Pipeline
from pyspark.ml.functions import vector_to_array
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.ml.classification import (GBTClassifier, LogisticRegression,
                                       RandomForestClassifier)
from pyspark.ml.evaluation import BinaryClassificationEvaluator

DB = "quake"
FEATS_T = ["hour_sin", "hour_cos", "is_daytime", "is_weekend"]
FEATS_S = ["depth", "mag", "nst", "gap", "dmin", "rms", "horizontal_error",
           "depth_error", "mag_nst", "mt_ml", "mt_md", "mt_mc"]
FEATS_L = ["latitude", "longitude", "cell_blast_rate"]
FEATURE_SETS = {"T": FEATS_T, "TS": FEATS_T + FEATS_S, "TSL": FEATS_T + FEATS_S + FEATS_L}
# 可能缺失、需要填补的列
IMPUTE_COLS = ["depth", "mag", "nst", "gap", "dmin", "rms",
               "horizontal_error", "depth_error", "mag_nst"]
SMOOTH_M = 20.0     # cell_blast_rate 的平滑强度（相当于 20 个先验样本）

METRIC_SCHEMA = StructType([
    StructField("exp_id", StringType()), StructField("model", StringType()),
    StructField("feature_set", StringType()), StructField("split_type", StringType()),
    StructField("neg_ratio", IntegerType()), StructField("fold", IntegerType()),
    StructField("n_train", LongType()), StructField("n_test", LongType()),
    StructField("n_pos_test", LongType()), StructField("beta", DoubleType()),
    StructField("auc_roc", DoubleType()), StructField("auc_pr", DoubleType()),
    StructField("precision_cal", DoubleType()), StructField("recall_cal", DoubleType()),
    StructField("f1_cal", DoubleType()), StructField("train_seconds", DoubleType()),
])
METRIC_COLS = [f.name for f in METRIC_SCHEMA.fields]



def make_classifier(name, quick):
    if name == "lr":
        return LogisticRegression(featuresCol="features", labelCol="label",
                                  maxIter=20 if quick else 50, regParam=0.001)
    if name == "rf":
        return RandomForestClassifier(featuresCol="features", labelCol="label",
                                      numTrees=10 if quick else 50, maxDepth=5 if quick else 8,
                                      subsamplingRate=0.8, seed=42)
    if name == "gbt":
        return GBTClassifier(featuresCol="features", labelCol="label",
                             maxIter=5 if quick else 30, maxDepth=3 if quick else 5,
                             stepSize=0.1, subsamplingRate=0.8, seed=42)
    raise ValueError("未知模型：" + name)


def make_pipeline(model_name, feature_set, quick):
    feats = FEATURE_SETS[feature_set]
    stages, in_cols = [], []
    need_imp = [c for c in feats if c in IMPUTE_COLS]
    if need_imp:
        stages.append(Imputer(strategy="median", inputCols=need_imp,
                              outputCols=[c + "_imp" for c in need_imp]))
    for c in feats:
        in_cols.append(c + "_imp" if c in need_imp else c)
    stages.append(VectorAssembler(inputCols=in_cols, outputCol="features"))
    stages.append(make_classifier(model_name, quick))
    return Pipeline(stages=stages)


def add_cell_rate(train, test):
    """目标编码：0.1 度网格的爆破占比，只用训练折统计。"""
    prior = float(train.agg(F.avg("label")).first()[0])
    cell = (train.groupBy("glat01", "glon01")
            .agg(F.count(F.lit(1)).alias("c_n"), F.sum("label").alias("c_nb")))
    # 训练集：留一法，扣掉样本自己（否则模型等于直接看到了答案）
    tr = (train.join(cell, ["glat01", "glon01"], "left")
          .withColumn("cell_blast_rate",
                      (F.col("c_nb") - F.col("label") + SMOOTH_M * prior)
                      / (F.col("c_n") - 1.0 + SMOOTH_M))
          .drop("c_n", "c_nb"))
    # 测试集：直接用训练折的统计；训练时没出现过的网格退回先验
    te = (test.join(cell, ["glat01", "glon01"], "left")
          .withColumn("cell_blast_rate",
                      F.when(F.col("c_n").isNull(), F.lit(prior))
                      .otherwise((F.col("c_nb") + SMOOTH_M * prior) / (F.col("c_n") + SMOOTH_M)))
          .drop("c_n", "c_nb"))
    return tr, te


def undersample(train, neg_ratio, max_pos, max_train, seed):
    """只对训练集做负采样。返回 (采样后的训练集, 负样本保留比例 beta)。"""
    n_pos = train.filter("label = 1").count()
    n_neg = train.filter("label = 0").count()
    pos_frac = min(1.0, float(max_pos) / max(n_pos, 1))
    if neg_ratio > 0:
        neg_frac = min(1.0, neg_ratio * n_pos * pos_frac / max(n_neg, 1))
    else:                               # 不做负采样：只在总量过大时等比例抽稀
        pos_frac = neg_frac = min(1.0, float(max_train) / max(n_pos + n_neg, 1))
    pos = train.filter("label = 1")
    neg = train.filter("label = 0")
    if pos_frac < 1.0:
        pos = pos.sample(False, pos_frac, seed)
    if neg_frac < 1.0:
        neg = neg.sample(False, neg_frac, seed)
    beta = neg_frac / pos_frac          # 负样本相对正样本的保留比例
    return pos.union(neg), beta


def evaluate(pred, beta, ev_roc, ev_pr):
    auc_roc = float(ev_roc.evaluate(pred))
    auc_pr = float(ev_pr.evaluate(pred))
    d = pred.withColumn("p", vector_to_array("probability")[1])
    d = d.withColumn("p_cal", F.lit(beta) * F.col("p")
                     / (F.lit(beta) * F.col("p") + 1.0 - F.col("p")))
    r = d.agg(
        F.sum(F.when((F.col("p_cal") >= 0.5) & (F.col("label") == 1), 1).otherwise(0)).alias("tp"),
        F.sum(F.when((F.col("p_cal") >= 0.5) & (F.col("label") == 0), 1).otherwise(0)).alias("fp"),
        F.sum(F.when((F.col("p_cal") < 0.5) & (F.col("label") == 1), 1).otherwise(0)).alias("fn"),
    ).first()
    tp, fp, fn = float(r["tp"]), float(r["fp"]), float(r["fn"])
    prec = tp / (tp + fp) if tp + fp > 0 else 0.0
    rec = tp / (tp + fn) if tp + fn > 0 else 0.0
    f1 = 2 * prec * rec / (prec + rec) if prec + rec > 0 else 0.0
    return auc_roc, auc_pr, prec, rec, f1, d


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--log-csv", help="逐折落盘的指标副本")
    ap.add_argument("--exp", default="all", choices=["A", "B", "C", "all"])
    ap.add_argument("--folds", type=int, default=5, help="实际要跑的折数（1 到 5）")
    ap.add_argument("--main-model", default="gbt", choices=["lr", "rf", "gbt"])
    ap.add_argument("--neg-ratio", type=int, default=5, help="默认的负正采样比")
    ap.add_argument("--max-pos", type=int, default=40000, help="每折训练集正样本上限")
    ap.add_argument("--max-train", type=int, default=600000, help="不采样时训练集行数上限")
    ap.add_argument("--quick", action="store_true", help="冒烟模式：1 折 + 小模型")
    args = ap.parse_args()
    n_folds = 1 if args.quick else max(1, min(5, args.folds))

    spark = (SparkSession.builder.appName("quake_ml_experiments")
             .config("spark.sql.ansi.enabled", "false")
             .enableHiveSupport().getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    base = (spark.table(DB + ".ml_event_sample")
            .withColumn("label", F.col("label").cast("double"))
            .withColumn("sfold", F.expr("cast(pmod(7 * blat2 + 13 * blon2, 5) as int)"))
            .withColumn("rfold", F.expr("cast(pmod(hash(event_id), 5) as int)"))
            .cache())
    n_all = base.count()
    n_pos = base.filter("label = 1").count()
    print("样本量 %d，其中爆破 %d（%.2f%%）" % (n_all, n_pos, 100.0 * n_pos / max(n_all, 1)))
    print("各空间折的样本数与正样本数：")
    base.groupBy("sfold").agg(F.count(F.lit(1)).alias("n"), F.sum("label").alias("n_blast")) \
        .orderBy("sfold").show()

    ev_roc = BinaryClassificationEvaluator(rawPredictionCol="rawPrediction", labelCol="label",
                                           metricName="areaUnderROC")
    ev_pr = BinaryClassificationEvaluator(rawPredictionCol="rawPrediction", labelCol="label",
                                          metricName="areaUnderPR")
    memo = {}            # (model, fs, split, ratio, fold) -> 指标，避免同一配置重复训练
    # 折外预测只在"5 折跑全"时重写；冒烟模式仅在该表还不存在时写一份，避免覆盖正式结果
    has_oof = "ml_oof_prediction" in [t.name for t in spark.catalog.listTables(DB)]
    oof_state = {"first": True,
                 "enabled": n_folds == 5 or (args.quick and not has_oof)}
    if not oof_state["enabled"]:
        print("提示：本次不是完整 5 折，不改写 ml_oof_prediction")

    def run_one(model, fs, split, ratio, fold):
        key = (model, fs, split, ratio, fold)
        if key in memo:
            return memo[key]
        fold_col = "sfold" if split == "spatial" else "rfold"
        train = base.filter(F.col(fold_col) != fold)
        test = base.filter(F.col(fold_col) == fold)
        if fs == "TSL":
            train, test = add_cell_rate(train, test)
        n_test = test.count()
        n_pos_test = test.filter("label = 1").count()
        if n_pos_test == 0 or n_pos_test == n_test:
            print("  跳过 %s：测试折只有一个类别" % (key,))
            memo[key] = None
            return None
        train_s, beta = undersample(train, ratio, args.max_pos, args.max_train, 42 + fold)
        train_s = train_s.select("label", *FEATURE_SETS[fs]).cache()
        n_train = train_s.count()
        t0 = time.time()
        fitted = make_pipeline(model, fs, args.quick).fit(train_s)
        sec = time.time() - t0
        pred = fitted.transform(test).select("event_id", "label", "rawPrediction",
                                             "probability").cache()
        auc_roc, auc_pr, prec, rec, f1, scored = evaluate(pred, beta, ev_roc, ev_pr)
        # 主模型 + TS + spatial + 默认采样比：保存折外预测，给 b 值分析当"模型清洗后的目录"
        if (oof_state["enabled"] and model == args.main_model and fs == "TS"
                and split == "spatial" and ratio == args.neg_ratio):
            oof = scored.select("event_id", "label", F.col("p_cal").alias("p_blast"),
                                F.lit(fold).alias("fold"))
            mode = "overwrite" if oof_state["first"] else "append"
            oof.write.mode(mode).format("orc").saveAsTable(DB + ".ml_oof_prediction")
            oof_state["first"] = False
        pred.unpersist(blocking=True)
        train_s.unpersist(blocking=True)
        res = (n_train, n_test, n_pos_test, beta, auc_roc, auc_pr, prec, rec, f1, sec)
        memo[key] = res
        print("  %-3s %-3s %-7s ratio=%-2d fold=%d  AUC=%.4f  PR-AUC=%.4f  F1=%.4f  (%.0fs)"
              % (model, fs, split, ratio, fold, auc_roc, auc_pr, f1, sec))
        return res

    plans = []
    if args.exp in ("A", "all"):
        for model in ["lr", "rf", "gbt"]:
            for fs in ["TS", "TSL"]:
                for split in ["random", "spatial"]:
                    plans.append(("A", model, fs, split, args.neg_ratio))
    if args.exp in ("B", "all"):
        for fs in ["T", "TS", "TSL"]:
            plans.append(("B", args.main_model, fs, "spatial", args.neg_ratio))
    if args.exp in ("C", "all"):
        for ratio in [1, 5, 10, 0]:
            plans.append(("C", args.main_model, "TS", "spatial", ratio))

    rows = []
    if args.log_csv:
        with open(args.log_csv, "w", newline="") as out:
            csv.writer(out).writerow(METRIC_COLS)
    for exp, model, fs, split, ratio in plans:
        print("实验 %s：model=%s features=%s split=%s neg_ratio=%d" % (exp, model, fs, split, ratio))
        for fold in range(n_folds):
            res = run_one(model, fs, split, ratio, fold)
            if res is not None:
                rows.append((exp, model, fs, split, ratio, fold) + res)
                if args.log_csv:
                    with open(args.log_csv, "a", newline="") as out:
                        csv.writer(out).writerow(rows[-1])

    # ---------------- 结果落 Hive（制表符文本表，便于 Sqoop 导出） ----------------
    spark.sql("""
        CREATE TABLE IF NOT EXISTS {db}.ads_model_metrics (
          exp_id STRING, model STRING, feature_set STRING, split_type STRING, neg_ratio INT, fold INT,
          n_train BIGINT, n_test BIGINT, n_pos_test BIGINT, beta DOUBLE,
          auc_roc DOUBLE, auc_pr DOUBLE, precision_cal DOUBLE, recall_cal DOUBLE,
          f1_cal DOUBLE, train_seconds DOUBLE)
        ROW FORMAT DELIMITED FIELDS TERMINATED BY '\\t' STORED AS TEXTFILE""".format(db=DB))
    done_exps = sorted(set(r[0] for r in rows))
    # 本次没跑的实验保留旧结果；本次跑了的实验整体替换
    old = [tuple(r[c] for c in METRIC_COLS)
           for r in spark.table(DB + ".ads_model_metrics").collect() if r["exp_id"] not in done_exps]
    spark.createDataFrame(old + rows, METRIC_SCHEMA) \
        .write.insertInto(DB + ".ads_model_metrics", overwrite=True)

    spark.sql("DROP TABLE IF EXISTS {db}.ads_model_summary".format(db=DB))
    spark.sql("""
        CREATE TABLE {db}.ads_model_summary
        ROW FORMAT DELIMITED FIELDS TERMINATED BY '\\t' STORED AS TEXTFILE AS
        SELECT exp_id, model, feature_set, split_type, neg_ratio, COUNT(*) AS n_folds,
               ROUND(AVG(auc_roc), 4) AS auc_roc_mean, ROUND(COALESCE(STDDEV_SAMP(auc_roc), 0), 4) AS auc_roc_std,
               ROUND(AVG(auc_pr), 4)  AS auc_pr_mean,  ROUND(COALESCE(STDDEV_SAMP(auc_pr), 0), 4)  AS auc_pr_std,
               ROUND(AVG(precision_cal), 4) AS precision_mean,
               ROUND(AVG(recall_cal), 4)    AS recall_mean,
               ROUND(AVG(f1_cal), 4)        AS f1_mean,
               ROUND(AVG(train_seconds), 1) AS train_seconds_mean
        FROM {db}.ads_model_metrics
        GROUP BY exp_id, model, feature_set, split_type, neg_ratio""".format(db=DB))
    print("汇总结果：")
    spark.table(DB + ".ads_model_summary").orderBy("exp_id", "model", "feature_set", "split_type",
                                                   "neg_ratio").show(100, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
