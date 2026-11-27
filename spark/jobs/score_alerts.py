"""Partie 4 (amont) - Scoring Spark : les transactions marquées frauduleuses par le modèle
deviennent des alertes MongoDB, avec score de risque et motifs lisibles pour l'agent IA."""
import json, sys
from pyspark.sql import SparkSession, functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array

HDFS = "hdfs://namenode:8020"
MODEL = sys.argv[1] if len(sys.argv) > 1 else "random_forest"
spark = SparkSession.builder.appName("score_alerts").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

model = PipelineModel.load(f"{HDFS}/models/{MODEL}")
pred = model.transform(spark.read.parquet(f"{HDFS}/datalake/ml/test")) \
            .withColumn("score", F.round(vector_to_array("probability")[1], 4))

# Motifs du score : règles métier lisibles, calculées sur les variables du modèle
rules = [
    ((F.col("oldbalanceOrg") > 0) & (F.col("newbalanceOrig") == 0), "Le compte émetteur a été entièrement vidé par l'opération"),
    (F.abs("errorBalanceOrig") > 0.01, "Le solde émetteur ne varie pas du montant de l'opération (incohérence comptable)"),
    (F.abs("errorBalanceDest") > 0.01, "Le solde du destinataire ne reflète pas le montant reçu"),
    ((F.col("oldbalanceDest") == 0) & (F.col("newbalanceDest") == 0), "Compte destinataire à solde nul avant et après (compte de transit possible)"),
    (F.col("amount") >= 1_000_000, "Montant élevé (≥ 1 000 000)"),
    ((F.col("dest_nb_past") > 0) & (F.col("amount") > 3 * (F.col("amount") - F.col("amount_dev_dest"))),
     "Montant plus de 3 fois supérieur à la moyenne reçue par le destinataire"),
    (F.col("dest_tx_hour") >= 3, "Destinataire sollicité au moins 3 fois dans la même heure"),
    (F.col("is_night") == 1, "Opération réalisée de nuit (entre 0 h et 6 h)"),
]
motifs = F.filter(F.array(*[F.when(c, F.lit(m)) for c, m in rules]), lambda x: x.isNotNull())

rf = model.stages[-1]
top = sorted(zip(model.stages[0].getInputCols(), map(float, rf.featureImportances)), key=lambda x: -x[1])[:5] \
    if MODEL == "random_forest" else []

alerts = (pred.filter("prediction = 1")
          .select(F.col("transaction_id").alias("_id"), "transaction_id", "step", "event_time", "type", "amount",
                  "nameOrig", "oldbalanceOrg", "newbalanceOrig", "nameDest", "oldbalanceDest", "newbalanceDest",
                  "score", motifs.alias("motifs"), F.col("isFraud").alias("verite_terrain"))
          .withColumn("modele", F.lit(MODEL))
          .withColumn("variables_influentes", F.lit(json.dumps(dict((k, round(v, 3)) for k, v in top))))
          .withColumn("statut", F.lit("nouvelle")))

alerts.write.format("mongodb").mode("overwrite").option("connection.uri", "mongodb://mongodb:27017") \
      .option("database", "frauddb").option("collection", "alerts").save()
print("alertes", alerts.count(), "dont vraies fraudes", alerts.filter("verite_terrain = 1").count())
