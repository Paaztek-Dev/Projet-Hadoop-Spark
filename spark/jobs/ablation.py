"""Étude d'ablation : performances sans les variables comptables (artefacts suspectés de PaySim).
Même découpage que ml_train.py : test relu sur HDFS, train = le reste."""
import json, os
from pyspark.sql import SparkSession, functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from features import FEATURES, build_features

HDFS = "hdfs://namenode:8020"
spark = SparkSession.builder.appName("ablation").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = build_features(spark.read.parquet(f"{HDFS}/datalake/transactions"))
n, n_pos = df.count(), df.filter("label = 1").count()
df = df.withColumn("weight", F.when(F.col("label") == 1, n / (2 * n_pos)).otherwise(n / (2 * (n - n_pos))))
test = spark.read.parquet(f"{HDFS}/datalake/ml/test").cache()
train = df.join(test.select("transaction_id"), "transaction_id", "left_anti").cache()

ERREURS = ["errorBalanceOrig", "errorBalanceDest"]
SOLDES = ERREURS + ["oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest"]
JEUX = {"complet": FEATURES,
        "sans_erreurs_de_solde": [f for f in FEATURES if f not in ERREURS],
        "sans_aucune_variable_de_solde": [f for f in FEATURES if f not in SOLDES]}


def modeles(cols):
    a = VectorAssembler(inputCols=cols, outputCol="features")
    return {"logistic_regression": Pipeline(stages=[a, StandardScaler(inputCol="features", outputCol="scaled"),
                LogisticRegression(featuresCol="scaled", weightCol="weight", maxIter=100)]),
            "random_forest": Pipeline(stages=[a, RandomForestClassifier(weightCol="weight", numTrees=100,
                                                                         maxDepth=10, seed=42)])}


res = {"train": train.count(), "test": test.count()}
for jeu, cols in JEUX.items():
    res[jeu] = {"variables": cols}
    for name, pipe in modeles(cols).items():
        model = pipe.fit(train)
        pred = model.transform(test).cache()
        cm = {(int(r["label"]), int(r["prediction"])): r["count"]
              for r in pred.groupBy("label", "prediction").count().collect()}
        tp, fn, fp = cm.get((1, 1), 0), cm.get((1, 0), 0), cm.get((0, 1), 0)
        r = {"auc_roc": BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(pred),
             "auc_pr": BinaryClassificationEvaluator(metricName="areaUnderPR").evaluate(pred),
             "recall": tp / (tp + fn), "precision": tp / (tp + fp) if tp + fp else 0.0,
             "TP": tp, "FN": fn, "FP": fp}
        if name == "random_forest":
            r["top_importances"] = dict(sorted(zip(cols, map(float, model.stages[-1].featureImportances)),
                                               key=lambda x: -x[1])[:5])
        res[jeu][name] = r
        pred.unpersist()
        print(jeu, name, {k: round(v, 4) if isinstance(v, float) else v for k, v in r.items()}, flush=True)

if os.path.exists("/opt/results/ablation.json"):  # fichier éventuellement créé par un autre utilisateur
    os.remove("/opt/results/ablation.json")
json.dump(res, open("/opt/results/ablation.json", "w"), indent=2)
