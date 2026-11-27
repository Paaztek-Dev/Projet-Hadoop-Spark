#!/usr/bin/env bash
# Démonstration de bout en bout : Kafka → Spark Streaming → HDFS → MongoDB → Gephi → MLlib → agent IA.
# Repart d'un cluster VIDE (docker compose down -v). Les résultats du mémoire (results/, agent/outputs/)
# sont sauvegardés au début et restaurés à la fin. AUTO=1 enchaîne sans pause.
set -e
cd "$(dirname "$0")/.."
LIVE=${LIVE:-20000}   # transactions envoyées « en direct »…
RATE=${RATE:-500}     # …à ce débit (messages/s)
TOTAL=$(($(wc -l < data/paysim.csv) - 1))
SUBMIT="docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 6g --executor-memory 18g --py-files /opt/jobs/features.py"
MONGO="docker exec mongodb mongosh frauddb --quiet --eval"

etape() { echo; echo "════════ $1 ════════"; [ -n "$AUTO" ] || read -rp "[Entrée pour lancer] "; }
offsets() {  # nb de messages Kafka consommés par une requête de streaming
  f=$(docker exec namenode hdfs dfs -ls /checkpoints/$1/offsets 2>/dev/null | awk '{print $8}' | sort -V | tail -1)
  [ -z "$f" ] && { echo 0; return; }
  docker exec namenode hdfs dfs -cat "$f" | tail -1 | python3 -c "import sys,json;print(sum(json.loads(sys.stdin.read())['transactions'].values()))"
}

SAVE=$(mktemp -d); cp -a results agent/outputs "$SAVE"/
# Restauration du contenu sans recréer les dossiers (ils sont montés dans les conteneurs)
trap 'rm -rf results/* agent/outputs/*; cp -a "$SAVE"/results/. results/; cp -a "$SAVE"/outputs/. agent/outputs/; rm -rf "$SAVE"; echo "Résultats du mémoire restaurés."' EXIT

etape "0. Démarrage d'un cluster vide"
docker compose down -v
chmod a+w results
docker compose up -d --build
docker compose build producer agent
until docker exec namenode hdfs dfsadmin -report 2>/dev/null | grep -q "Live datanodes (1)"; do sleep 3; done
until curl -s localhost:8080/json/ | grep -q ALIVE; do sleep 2; done
docker compose ps --format 'table {{.Name}}\t{{.Status}}'

etape "1. Partie 1 — Lancement du job Spark Structured Streaming"
docker exec -d spark-master bash -c '/opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 8g --total-executor-cores 6 /opt/jobs/streaming_hdfs.py > /tmp/streaming.log 2>&1'
until docker exec spark-master grep -q "_id" /tmp/streaming.log 2>/dev/null; do sleep 3; done
echo "Streaming prêt. Spark UI : http://localhost:8080 — HDFS : http://localhost:9870"

etape "2. Flux en direct : $LIVE transactions à $RATE msg/s (métriques par minute)"
docker compose run --rm -T producer --rate "$RATE" --limit "$LIVE" &
timeout $((LIVE / RATE + 30)) docker exec spark-master tail -n 0 -f /tmp/streaming.log | grep -vE "WARN|INFO" || true
wait

etape "3. Métriques temps réel stockées dans MongoDB (metrics_minute)"
$MONGO 'db.metrics_minute.find().sort({minute:1, type:1}).forEach(d => print(d.minute.toISOString().slice(11, 16), d.type.padEnd(9), "transactions:", Number(d.nb_transactions), " montant:", d.montant_total, " fraudes:", Number(d.nb_fraudes)))'

etape "4. Envoi du reste du dataset à vitesse maximale"
docker compose run --rm -T producer --skip "$LIVE"
until [ "$(offsets transactions)" -ge "$TOTAL" ] && [ "$(offsets metrics)" -ge "$TOTAL" ]; do
  echo "  ingestion Spark : $(offsets transactions) / $TOTAL"; sleep 10
done
docker exec namenode hdfs dfs -du -h /datalake/transactions
# Ingestion terminée : on arrête le streaming pour libérer les ressources du worker
docker exec spark-master pkill -f streaming_hdfs.py || true
while curl -s localhost:8080/json/ | python3 -c "import sys,json;sys.exit(0 if any(a['name']=='streaming_hdfs' for a in json.load(sys.stdin)['activeapps']) else 1)"; do sleep 2; done

etape "5. Partie 2 — Graphe HDFS → MongoDB, export pour Gephi"
$SUBMIT /opt/jobs/graph_to_mongo.py 2>/dev/null
docker exec mongodb mongoexport --quiet -d frauddb -c graph_edges --type=csv --fields Source,Target,Weight,montant_total,nb_fraudes,tx_type -o /tmp/edges.csv
docker exec mongodb head -5 /tmp/edges.csv
echo "→ Montrer les captures Gephi (gephi/captures/) : modularité, hub C803116137, laboratoire de données."

etape "6. Partie 3 — Entraînement Spark MLlib : Régression Logistique vs Random Forest"
$SUBMIT /opt/jobs/ml_train.py > /dev/null 2>&1
python3 - <<'PY'
import json
d = json.load(open("results/ml_metrics.json"))
print(f"{'modèle':22}{'AUC-ROC':>9}{'AUC-PR':>9}{'rappel':>9}{'précision':>11}   matrice de confusion")
for m in ("logistic_regression", "random_forest"):
    r = d[m]
    print(f"{m:22}{r['auc_roc']:9.4f}{r['auc_pr']:9.4f}{r['recall']:9.4f}{r['precision']:11.4f}   {r['confusion']}")
PY

etape "7. Partie 4 — Scoring : les fraudes prédites deviennent des alertes MongoDB"
$SUBMIT /opt/jobs/score_alerts.py 2>/dev/null
$MONGO 'printjson(db.alerts.find({}, {score:1, type:1, amount:1, motifs:1}).sort({score:-1}).limit(1).toArray())'

etape "8. Agent IA (qwen3.8:27b) : explication conseiller + email client"
docker compose run --rm agent --limit 2
cat "$(ls -t agent/outputs/*.md | head -1)"

echo; echo "════════ Fin de la démonstration ════════"
