"""Analyse exploratoire du Data Lake (chiffres repris dans le rapport)."""
import json, os
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("eda").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
df = spark.read.parquet("hdfs://namenode:8020/datalake/transactions").cache()

fraud_dest = df.filter("isFraud = 1").select("nameDest").distinct()
in_deg = df.groupBy("nameDest").count()
res = {
    "lignes": df.count(),
    "par_type": {r["type"]: {"n": r["n"], "fraudes": r["f"], "montant_moyen": round(r["m"], 2)}
                 for r in df.groupBy("type").agg(F.count("*").alias("n"), F.sum("isFraud").alias("f"),
                                                 F.avg("amount").alias("m")).collect()},
    "comptes_emetteurs_distincts": df.select("nameOrig").distinct().count(),
    "comptes_destinataires_distincts": df.select("nameDest").distinct().count(),
    "emetteurs_repetes": df.groupBy("nameOrig").count().filter("count > 1").count(),
    "destinataires_de_fraude": fraud_dest.count(),
    "degre_entrant_moyen_dest_fraude": in_deg.join(fraud_dest, "nameDest").agg(F.avg("count")).first()[0],
    "degre_entrant_max_dest_fraude": in_deg.join(fraud_dest, "nameDest").agg(F.max("count")).first()[0],
    "aretes_vers_dest_fraude_transfer_cashout": df.filter(F.col("type").isin("TRANSFER", "CASH_OUT"))
                                                  .join(fraud_dest, "nameDest").count(),
    "isFlaggedFraud": df.filter("isFlaggedFraud = 1").count(),
    "fraudes_par_heure_du_jour": {r["hour_of_day"]: [r["n"], r["f"]] for r in
                                  df.groupBy("hour_of_day").agg(F.count("*").alias("n"), F.sum("isFraud").alias("f")).collect()},
}
print(json.dumps(res, indent=2))
if os.path.exists("/opt/results/eda.json"):  # fichier éventuellement créé par un autre utilisateur
    os.remove("/opt/results/eda.json")
json.dump(res, open("/opt/results/eda.json", "w"), indent=2)
