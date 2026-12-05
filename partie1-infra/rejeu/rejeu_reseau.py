"""
Rejeu de messages réseau enregistrés vers Kafka (SCRUM-62).

Relit des messages déjà stockés par le job streaming (Parquet exporté de HDFS,
/data/stream/messages) et les renvoie dans Kafka, dans leur ordre et avec
leurs écarts de temps d'origine (accélérés si besoin). Le reste du pipeline
(streaming, modèles, InfluxDB, Grafana) réagit comme avec les vrais routeurs :
c'est la solution de secours de la démo, sans démarrer GNS3.

Par défaut, les horodatages sont décalés pour que le rejeu se passe « maintenant ».

Exemples :
    python rejeu_reseau.py --donnees donnees_reelles --dry-run
    python rejeu_reseau.py --donnees donnees_reelles --types syslog \
        --debut 2026-12-01T10:33:00Z --fin 2026-12-01T10:40:00Z --vitesse 5
"""

import argparse
import json
import time
from datetime import datetime, timezone

import pandas as pd

TOPIC_PAR_TYPE = {"syslog": "network-syslog", "snmp": "network-metrics",
                  "sim": "network-metrics", "smart": "servers-smart"}
TYPE_PAR_TOPIC = {"network-syslog": "syslog", "network-metrics": "snmp", "servers-smart": "smart"}
CHAMPS = ["schema_version", "source", "type", "device_id", "device_type", "timestamp",
          "metrics", "meta", "message", "severity", "label"]


def en_dict(valeur):
    """Les colonnes map de Parquet arrivent en liste de paires (clé, valeur)."""
    if isinstance(valeur, dict):
        return valeur
    if valeur is None or (isinstance(valeur, float) and pd.isna(valeur)):
        return {}
    return {k: v for k, v in valeur}


def propre(valeur):
    if valeur is None or (isinstance(valeur, float) and pd.isna(valeur)):
        return None
    return valeur.item() if hasattr(valeur, "item") else valeur


def charger(args):
    logs = pd.read_parquet(args.donnees)
    if "type" not in logs.columns:
        logs["type"] = logs["topic"].map(TYPE_PAR_TOPIC)
    logs["type"] = logs["type"].astype(str)
    logs["event_time"] = pd.to_datetime(logs["timestamp"], utc=True)

    logs = logs[logs["type"].isin(args.types)]
    if args.device:
        logs = logs[logs["device_id"].isin(args.device)]
    if args.debut:
        logs = logs[logs["event_time"] >= pd.Timestamp(args.debut)]
    if args.fin:
        logs = logs[logs["event_time"] <= pd.Timestamp(args.fin)]
    return logs.sort_values("event_time").reset_index(drop=True)


def message(ligne, horodatage):
    contenu = {c: propre(ligne.get(c)) for c in CHAMPS}
    contenu["metrics"] = {k: propre(v) for k, v in en_dict(ligne.get("metrics")).items()}
    contenu["meta"] = {k: propre(v) for k, v in en_dict(ligne.get("meta")).items()}
    contenu["timestamp"] = horodatage.strftime("%Y-%m-%dT%H:%M:%SZ")
    # Entiers dans le format commun, mais lus en décimaux quand la colonne a des vides
    for champ in ("severity", "label"):
        if contenu[champ] is not None:
            contenu[champ] = int(contenu[champ])
    return contenu


def rejouer(logs, args):
    producteur = None
    if not args.dry_run:
        from kafka import KafkaProducer
        producteur = KafkaProducer(bootstrap_servers=args.kafka,
                                   key_serializer=lambda k: k.encode("utf-8"),
                                   value_serializer=lambda v: json.dumps(v).encode("utf-8"))

    origine = logs["event_time"].iloc[0]
    depart = datetime.now(timezone.utc)
    for _, ligne in logs.iterrows():
        ecart = (ligne["event_time"] - origine).total_seconds() / args.vitesse
        attente = ecart - (datetime.now(timezone.utc) - depart).total_seconds()
        if attente > 0 and not args.dry_run:
            time.sleep(attente)

        horodatage = depart + (ligne["event_time"] - origine) / args.vitesse \
            if args.heure_actuelle else ligne["event_time"]
        contenu = message(ligne, horodatage)
        topic = TOPIC_PAR_TYPE[contenu["type"]]
        resume = (contenu["message"] or json.dumps(contenu["metrics"]))[:70]
        print(f"{contenu['timestamp']}  {topic:<16} {contenu['device_id']:<6} {resume}")
        if producteur:
            producteur.send(topic, key=contenu["device_id"], value=contenu)

    if producteur:
        producteur.flush()
    print(f"\n{len(logs)} messages rejoués")


def lire_arguments():
    parser = argparse.ArgumentParser(description="Rejeu de messages réseau enregistrés vers Kafka")
    parser.add_argument("--donnees", required=True, help="dossier Parquet exporté de /data/stream/messages")
    parser.add_argument("--kafka", default="localhost:9092")
    parser.add_argument("--types", nargs="+", default=["syslog", "snmp"], choices=list(TOPIC_PAR_TYPE))
    parser.add_argument("--device", nargs="+", help="routeurs à garder, par exemple R1 R2")
    parser.add_argument("--debut", help="début de la période à rejouer (UTC), ex. 2026-12-01T10:33:00Z")
    parser.add_argument("--fin", help="fin de la période à rejouer (UTC)")
    parser.add_argument("--vitesse", type=float, default=1.0, help="2 = deux fois plus vite")
    parser.add_argument("--heure-origine", dest="heure_actuelle", action="store_false",
                        help="garder les horodatages d'origine au lieu de l'heure actuelle")
    parser.add_argument("--dry-run", action="store_true", help="afficher sans envoyer dans Kafka")
    return parser.parse_args()


def main():
    args = lire_arguments()
    logs = charger(args)
    if logs.empty:
        raise SystemExit("Aucun message ne correspond aux filtres")
    debut, fin = logs["event_time"].iloc[0], logs["event_time"].iloc[-1]
    print(f"{len(logs)} messages à rejouer, de {debut} à {fin}\n")
    rejouer(logs, args)


if __name__ == "__main__":
    main()
