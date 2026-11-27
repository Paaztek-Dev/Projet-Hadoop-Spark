"""Partie 2 - Extraction HDFS -> Data Lab MongoDB sous forme de graphe (nodes = comptes, edges = transactions).
Sous-graphe d'intérêt : transactions TRANSFER/CASH_OUT reçues par les comptes ayant reçu au moins une fraude."""
from pyspark.sql import SparkSession, functions as F

MONGO = "mongodb://mongodb:27017"
spark = SparkSession.builder.appName("graph_to_mongo").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
df = spark.read.parquet("hdfs://namenode:8020/datalake/transactions")

# Degré entrant global de chaque destinataire (tous types confondus)
in_deg = df.groupBy("nameDest").agg(F.count("*").alias("in_degree_global"))
fraud_dest = df.filter("isFraud = 1").select("nameDest").distinct()
sub = df.filter(F.col("type").isin("TRANSFER", "CASH_OUT")).join(fraud_dest, "nameDest")

# Edges agrégés par couple (émetteur, destinataire)
edges = sub.groupBy(F.col("nameOrig").alias("Source"), F.col("nameDest").alias("Target")).agg(
    F.count("*").alias("Weight"), F.round(F.sum("amount"), 2).alias("montant_total"),
    F.sum("isFraud").alias("nb_fraudes"), F.first("type").alias("tx_type"))

# Nodes : comptes avec leurs agrégats émis / reçus dans le sous-graphe
sent = sub.groupBy(F.col("nameOrig").alias("Id")).agg(
    F.round(F.sum("amount"), 2).alias("montant_emis"), F.sum("isFraud").alias("fraudes_emises"))
recv = sub.groupBy(F.col("nameDest").alias("Id")).agg(
    F.round(F.sum("amount"), 2).alias("montant_recu"), F.sum("isFraud").alias("fraudes_recues"))
nodes = (sent.join(recv, "Id", "full").na.fill(0)
         .join(in_deg.withColumnRenamed("nameDest", "Id"), "Id", "left").na.fill(0)
         .withColumn("Label", F.col("Id"))
         .withColumn("role", F.when(F.col("montant_recu") > 0, "destinataire").otherwise("emetteur"))
         .withColumn("suspect", ((F.col("fraudes_emises") + F.col("fraudes_recues")) > 0).cast("int"))
         .withColumn("_id", F.col("Id")))
edges = edges.withColumn("_id", F.concat_ws("->", "Source", "Target"))

for name, d in [("graph_nodes", nodes), ("graph_edges", edges)]:
    d.write.format("mongodb").mode("overwrite").option("connection.uri", MONGO) \
     .option("database", "frauddb").option("collection", name).save()
    print(name, d.count())
