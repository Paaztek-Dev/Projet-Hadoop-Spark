"""Partie 1 - Spark Structured Streaming : Kafka -> typage/nettoyage -> HDFS (Parquet)
+ métriques temps réel (volume par minute, montant total par type) -> MongoDB."""
from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020"
MONGO = "mongodb://mongodb:27017"
FIELDS = ["transaction_id", "step", "type", "amount", "nameOrig", "oldbalanceOrg",
          "newbalanceOrig", "nameDest", "oldbalanceDest", "newbalanceDest",
          "isFraud", "isFlaggedFraud", "timestamp"]
NUMERIC = ["amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest"]

spark = SparkSession.builder.appName("streaming_hdfs").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", "transactions")
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", 500000)
       .load())

# Le producteur envoie toutes les valeurs en texte : le typage est fait ici.
schema = "struct<" + ",".join(f"{c}:string" for c in FIELDS) + ">"
tx = raw.select(F.from_json(F.col("value").cast("string"), schema).alias("t")).select("t.*")

tx = (tx.withColumn("transaction_id", F.col("transaction_id").cast("long"))
        .withColumn("step", F.col("step").cast("int"))
        .withColumn("type", F.upper(F.trim("type")))
        .withColumn("isFraud", F.col("isFraud").cast("int"))
        .withColumn("isFlaggedFraud", F.col("isFlaggedFraud").cast("int"))
        .withColumn("event_time", F.to_timestamp("timestamp"))
        .drop("timestamp"))
for c in NUMERIC:
    tx = tx.withColumn(c, F.col(c).cast("double"))

# Nettoyage : champs obligatoires présents, montant positif, type connu
clean = tx.dropna(subset=["transaction_id", "step", "type", "amount", "nameOrig", "nameDest", "event_time"]) \
          .filter((F.col("amount") > 0) &
                  F.col("type").isin("PAYMENT", "TRANSFER", "CASH_OUT", "CASH_IN", "DEBIT")) \
          .withColumn("hour_of_day", F.col("step") % 24)

# 1) Persistance Data Lake (Parquet, partitionné par type)
(clean.writeStream.format("parquet")
      .option("path", f"{HDFS}/datalake/transactions")
      .option("checkpointLocation", f"{HDFS}/checkpoints/transactions")
      .partitionBy("type")
      .trigger(processingTime="10 seconds")
      .start())

# 2) Métriques temps réel : fenêtres d'une minute par type
metrics = (clean.withWatermark("event_time", "1 minute")
                .groupBy(F.window("event_time", "1 minute"), "type")
                .agg(F.count("*").alias("nb_transactions"),
                     F.round(F.sum("amount"), 2).alias("montant_total"),
                     F.sum("isFraud").alias("nb_fraudes"))
                .select(F.concat_ws("|", F.col("window.start").cast("string"), "type").alias("_id"),
                        F.col("window.start").alias("minute"), "type",
                        "nb_transactions", "montant_total", "nb_fraudes"))

def to_mongo(df, epoch_id):
    df.write.format("mongodb").mode("append") \
      .option("connection.uri", MONGO).option("database", "frauddb") \
      .option("collection", "metrics_minute").save()  # upsert sur _id (minute|type)
    df.orderBy("minute", "type").show(20, truncate=False)

(metrics.writeStream.outputMode("update").foreachBatch(to_mongo)
        .option("checkpointLocation", f"{HDFS}/checkpoints/metrics")
        .trigger(processingTime="10 seconds")
        .start())

spark.streams.awaitAnyTermination()
