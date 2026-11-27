"""Feature engineering partagé entre l'entraînement (ml_train) et le scoring (score_alerts)."""
from pyspark.sql import functions as F, Window

FEATURES = ["amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest",
            "errorBalanceOrig", "errorBalanceDest", "is_transfer", "hour_of_day", "is_night",
            "orig_tx_hour", "dest_tx_hour", "dest_nb_past", "amount_dev_dest"]


def build_features(df):
    # La fraude PaySim n'existe que sur TRANSFER et CASH_OUT (cf. analyse exploratoire)
    df = df.filter(F.col("type").isin("TRANSFER", "CASH_OUT"))
    # Incohérences de solde (le montant ne "tombe" pas juste côté émetteur / destinataire)
    df = df.withColumn("errorBalanceOrig", F.col("newbalanceOrig") + F.col("amount") - F.col("oldbalanceOrg")) \
           .withColumn("errorBalanceDest", F.col("oldbalanceDest") + F.col("amount") - F.col("newbalanceDest")) \
           .withColumn("is_transfer", (F.col("type") == "TRANSFER").cast("int")) \
           .withColumn("is_night", (F.col("hour_of_day") < 6).cast("int"))
    # Fréquence horaire : nb de transactions du compte dans la même heure (step)
    df = df.withColumn("orig_tx_hour", F.count("*").over(Window.partitionBy("nameOrig", "step"))) \
           .withColumn("dest_tx_hour", F.count("*").over(Window.partitionBy("nameDest", "step")))
    # Écart à la moyenne des transactions passées du compte destinataire (historique strictement antérieur)
    past = Window.partitionBy("nameDest").orderBy("step", "transaction_id") \
                 .rowsBetween(Window.unboundedPreceding, -1)
    df = df.withColumn("dest_nb_past", F.count("amount").over(past)) \
           .withColumn("amount_dev_dest", F.col("amount") - F.coalesce(F.avg("amount").over(past), F.col("amount")))
    return df.withColumn("label", F.col("isFraud").cast("double"))
