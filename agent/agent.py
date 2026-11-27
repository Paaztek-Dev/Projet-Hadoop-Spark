"""Partie 4 - Agent IA : pour chaque alerte de fraude produite par Spark,
1) récupère les métadonnées et le motif du score, 2) explique l'alerte au conseiller,
3) rédige l'email client. LLM local qwen3.8:27b servi par Ollama."""
import argparse, json, time
import requests
from pymongo import MongoClient

p = argparse.ArgumentParser()
p.add_argument("--limit", type=int, default=5)
p.add_argument("--model", default="qwen3.8:27b")
p.add_argument("--mongo", default="mongodb://localhost:27017")
p.add_argument("--ollama", default="http://localhost:11434")
args = p.parse_args()
db = MongoClient(args.mongo).frauddb


def llm(system, user):
    r = requests.post(f"{args.ollama}/api/chat", timeout=600, json={
        "model": args.model, "stream": False, "think": False, "options": {"temperature": 0.3},
        "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}]})
    r.raise_for_status()
    return r.json()["message"]["content"].strip()


# Étape 1 : récupération des métadonnées (alerte + contexte réseau du destinataire issu du Data Lab)
def contexte(alerte):
    dest = db.graph_nodes.find_one({"_id": alerte["nameDest"]}, {"in_degree_global": 1}) or {}
    return {
        "transaction": {k: alerte[k] for k in ("transaction_id", "type", "amount", "nameOrig", "nameDest",
                                               "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest")},
        "date_operation": alerte["event_time"].strftime("%d/%m/%Y à %H:%M"),
        "score_risque": alerte["score"],
        "motifs": alerte["motifs"],
        "variables_les_plus_influentes_du_modele": json.loads(alerte["variables_influentes"]),
        "destinataire": {"nb_transactions_recues_sur_la_periode": dest.get("in_degree_global")},
    }


SYS_CONSEILLER = ("Tu es un analyste fraude d'une banque. Tu expliques, en français simple et sans jargon "
                  "statistique, pourquoi une transaction a été bloquée par le modèle de détection. "
                  "Tu t'appuies uniquement sur les données fournies, sans rien inventer.")
SYS_CLIENT = ("Tu rédiges les emails du service sécurité d'une banque. Ton : rassurant, courtois, sécuritaire. "
              "Règles : ne jamais demander de mot de passe, code, numéro de carte ni d'informations personnelles ; "
              "ne mettre aucun lien ; demander au client de valider ou refuser l'opération directement dans son "
              "application bancaire ; ne pas mentionner de score ni de détail technique de détection.")

alertes = list(db.alerts.find({"statut": "nouvelle"}).sort("score", -1).limit(args.limit))
print(f"{len(alertes)} alerte(s) à traiter avec {args.model}")
for a in alertes:
    t0 = time.time()
    ctx = json.dumps(contexte(a), ensure_ascii=False, indent=2, default=str)
    # Étape 2 : explication pour le conseiller bancaire
    explication = llm(SYS_CONSEILLER,
                      f"Données de l'alerte :\n{ctx}\n\nRédige pour le conseiller bancaire une explication "
                      "vulgarisée (150 mots maximum) : ce qui s'est passé, pourquoi c'est suspect (motifs), "
                      "et l'action recommandée.")
    # Étape 3 : email personnalisé au client final
    email = llm(SYS_CLIENT,
                f"Données de l'opération :\n{ctx}\n\nRédige l'email au titulaire du compte {a['nameOrig']} "
                "(commence par une ligne « Objet : ... »). Rappelle la date, le type et le montant de l'opération, "
                "explique qu'elle a été suspendue par précaution et demande-lui de la valider ou de la refuser "
                "dans son application.")
    duree = round(time.time() - t0, 1)
    db.alerts.update_one({"_id": a["_id"]}, {"$set": {
        "explication_conseiller": explication, "email_client": email, "statut": "traitee",
        "llm": args.model, "duree_generation_s": duree}})
    with open(f"outputs/alerte_{a['_id']}.md", "w") as f:
        f.write(f"# Alerte {a['_id']} (score {a['score']}, fraude réelle : {a['verite_terrain']})\n\n"
                f"## Contexte transmis à l'agent\n```json\n{ctx}\n```\n\n"
                f"## Explication conseiller\n{explication}\n\n## Email client\n{email}\n")
    print(f"- alerte {a['_id']} traitée en {duree}s")
