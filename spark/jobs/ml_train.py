"""Partie 3 - Spark MLlib : Régression Logistique vs Random Forest pour prédire isFraud."""
import json, os, time
from pyspark.sql import SparkSession, functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from features import FEATURES, build_features

HDFS = "hdfs://namenode:8020"
spark = SparkSession.builder.appName("ml_train").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = build_features(spark.read.parquet(f"{HDFS}/datalake/transactions"))

# Pondération des classes (déséquilibre ~0,3 % de fraudes sur TRANSFER/CASH_OUT)
n, n_pos = df.count(), df.filter("label = 1").count()
df = df.withColumn("weight", F.when(F.col("label") == 1, n / (2 * n_pos)).otherwise(n / (2 * (n - n_pos))))

# Persistance avant le split : sans elle, randomSplit n'est pas déterministe d'un recalcul à l'autre
# (fonctions de fenêtre) et train/test pourraient se recouvrir.
df = df.persist()
train, test = df.randomSplit([0.8, 0.2], seed=42)
test.write.mode("overwrite").parquet(f"{HDFS}/datalake/ml/test")  # réutilisé par score_alerts.py
test = spark.read.parquet(f"{HDFS}/datalake/ml/test")
train = train.join(test.select("transaction_id"), "transaction_id", "left_anti").cache()

assembler = VectorAssembler(inputCols=FEATURES, outputCol="features")
models = {
    "logistic_regression": Pipeline(stages=[
        assembler, StandardScaler(inputCol="features", outputCol="scaled"),
        LogisticRegression(featuresCol="scaled", labelCol="label", weightCol="weight", maxIter=100)]),
    "random_forest": Pipeline(stages=[
        assembler, RandomForestClassifier(featuresCol="features", labelCol="label", weightCol="weight",
                                          numTrees=100, maxDepth=10, seed=42)]),
}

results = {"dataset": {"lignes_transfer_cashout": n, "fraudes": n_pos,
                       "train": train.count(), "test": test.count(),
                       "fraudes_test": test.filter("label = 1").count()}}
for name, pipe in models.items():
    t0 = time.time()
    model = pipe.fit(train)
    fit_s = time.time() - t0
    model.write().overwrite().save(f"{HDFS}/models/{name}")
    pred = model.transform(test).cache()
    auc = BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(pred)
    aupr = BinaryClassificationEvaluator(metricName="areaUnderPR").evaluate(pred)
    cm = {f"{int(r['label'])}_{int(r['prediction'])}": r["count"]
          for r in pred.groupBy("label", "prediction").count().collect()}
    tp, fn, fp, tn = (cm.get(k, 0) for k in ("1_1", "1_0", "0_1", "0_0"))
    recall, precision = tp / (tp + fn), tp / (tp + fp) if tp + fp else 0.0
    res = {"auc_roc": auc, "auc_pr": aupr, "recall": recall, "precision": precision,
           "f1": 2 * precision * recall / (precision + recall) if precision + recall else 0.0,
           "confusion": {"TP": tp, "FN": fn, "FP": fp, "TN": tn}, "fit_seconds": round(fit_s, 1)}
    last = model.stages[-1]
    if name == "random_forest":
        res["feature_importances"] = dict(sorted(zip(FEATURES, map(float, last.featureImportances)),
                                                 key=lambda x: -x[1]))
    else:
        res["coefficients"] = dict(zip(FEATURES, map(float, last.coefficients)))
    results[name] = res
    pred.unpersist()
    print(name, json.dumps(res, indent=2))

if os.path.exists("/opt/results/ml_metrics.json"):  # fichier éventuellement créé par un autre utilisateur
    os.remove("/opt/results/ml_metrics.json")
with open("/opt/results/ml_metrics.json", "w") as f:
    json.dump(results, f, indent=2)
spark.createDataFrame([(json.dumps(results),)], ["metrics"]).write.format("mongodb").mode("append") \
     .option("connection.uri", "mongodb://mongodb:27017").option("database", "frauddb") \
     .option("collection", "ml_metrics").save()
