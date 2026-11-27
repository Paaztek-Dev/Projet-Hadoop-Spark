# Détection de fraude — Big Data & IA générative

Pipeline : **Kafka → Spark Structured Streaming → HDFS (Parquet) → MongoDB → Gephi**, modèle **Spark MLlib** (Régression Logistique vs Random Forest) et **agent LLM** local (`qwen3.8:27b` via Ollama) qui explique les alertes et rédige l'email client.

Dataset : [PaySim](https://www.kaggle.com/datasets/ealaxi/paysim1) (non versionné, 494 Mo) : décompresser le CSV et le renommer `data/paysim.csv`.

## Arborescence
```
docker-compose.yml        cluster : zookeeper, kafka, namenode, datanode, spark-master/worker, mongodb (+ producer, agent)
hadoop.env                configuration HDFS
producer/producer.py      Partie 1 : producteur Kafka (transactions JSON)
spark/jobs/streaming_hdfs.py  Partie 1 : streaming Kafka → Parquet HDFS + métriques/minute → MongoDB
spark/jobs/eda.py         analyse exploratoire
spark/jobs/graph_to_mongo.py  Partie 2 : HDFS → MongoDB (graph_nodes / graph_edges)
gephi/                    exports CSV (nodes, edges) et captures Gephi
spark/jobs/features.py    Partie 3 : feature engineering
spark/jobs/ml_train.py    Partie 3 : LR vs RF, AUC / matrice de confusion / rappel
spark/jobs/ablation.py    Partie 3 : étude d'ablation (sans variables de solde)
spark/jobs/score_alerts.py    Partie 4 : scoring → collection alerts
agent/agent.py            Partie 4 : agent LLM (explication conseiller + email client)
demo/                     script de démonstration
results/                  métriques produites (eda.json, ml_metrics.json, ablation.json)
```

## Exécution
Prérequis : Docker Compose, et Ollama (qwen3.8:27b utilisé ici)

```bash
chmod a+w results gephi  
docker compose up -d --build
```
```bash
docker exec -d spark-master bash -c '/opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 8g --total-executor-cores 6 /opt/jobs/streaming_hdfs.py > /tmp/streaming.log 2>&1'
```
```bash
docker compose run --rm producer            # tout le dataset ; --rate 50 --limit 3000 pour une démo
```
Une fois l'ingestion terminée, arrêter le streaming pour libérer la mémoire du worker avant les jobs batch :
```bash
docker exec spark-master pkill -f streaming_hdfs.py
```
```bash
SUBMIT="docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 6g --executor-memory 18g --py-files /opt/jobs/features.py"
$SUBMIT /opt/jobs/eda.py
$SUBMIT /opt/jobs/graph_to_mongo.py
$SUBMIT /opt/jobs/ml_train.py
$SUBMIT /opt/jobs/ablation.py
$SUBMIT /opt/jobs/score_alerts.py
```
```bash
docker exec -u $(id -u) mongodb mongoexport -d frauddb -c graph_nodes --type=csv --fields Id,Label,role,suspect,montant_emis,montant_recu,fraudes_emises,fraudes_recues,in_degree_global -o /exports/nodes.csv
docker exec -u $(id -u) mongodb mongoexport -d frauddb -c graph_edges --type=csv --fields Source,Target,Weight,montant_total,nb_fraudes,tx_type -o /exports/edges.csv
```
```bash
docker compose run --rm agent --limit 5
```

Interfaces : Spark http://localhost:8080 · HDFS http://localhost:9870 · MongoDB `mongodb://localhost:27017` (base `frauddb`).

## Démonstration
```bash
demo/demo.sh
```
