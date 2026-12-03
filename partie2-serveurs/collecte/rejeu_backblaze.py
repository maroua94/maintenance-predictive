"""
Rejeu des relevés SMART Backblaze dans Kafka (partie 2).

Lit les fichiers CSV journaliers dans l'ordre des dates et envoie un message
par disque et par jour au format JSON commun (voir docs/format_json.md).
Un jour de relevés est envoyé toutes les --intervalle secondes, pour simuler
l'arrivée des données en continu.

Exemple :
    python partie2-serveurs/collecte/rejeu_backblaze.py \
        --fichiers "$HOME/data/backblaze/data_Q2_2026/2026-04-*.csv" \
        --kafka localhost:9092 --intervalle 10
"""

import argparse
import glob
import json
import os
import sys
import time

import pandas as pd

ATTRIBUTS = ["smart_5_raw", "smart_9_raw", "smart_187_raw",
             "smart_194_raw", "smart_197_raw", "smart_198_raw"]
COLONNES = ["date", "serial_number", "model", "capacity_bytes", "failure", *ATTRIBUTS]


def entier(valeur):
    """Valeur manquante -> None (null en JSON), sinon un entier."""
    return None if pd.isna(valeur) else int(valeur)


def lire_jour(chemin, modele):
    jour = pd.read_csv(chemin, usecols=lambda c: c in COLONNES)
    # Une colonne absente du fichier devient une colonne vide, pour garder le même schéma
    jour = jour.reindex(columns=COLONNES)
    if modele:
        jour = jour[jour["model"] == modele]
    return jour


def message(ligne):
    return {
        "schema_version": "1.0",
        "source": "backblaze",
        "type": "smart",
        "device_id": ligne.serial_number,
        "device_type": "disk",
        "timestamp": f"{ligne.date}T00:00:00Z",
        "metrics": {a: entier(getattr(ligne, a)) for a in ATTRIBUTS},
        "meta": {"model": ligne.model, "capacity_bytes": entier(ligne.capacity_bytes)},
        "message": None,
        "severity": None,
        "label": entier(ligne.failure),
    }


def creer_producteur(serveur):
    from kafka import KafkaProducer
    from kafka.errors import NoBrokersAvailable

    try:
        return KafkaProducer(
            bootstrap_servers=serveur,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            acks="all",
            linger_ms=50,
        )
    except NoBrokersAvailable:
        sys.exit(f"Kafka injoignable sur {serveur} : le conteneur kafka est-il démarré ?")


def lire_arguments():
    parser = argparse.ArgumentParser(description="Rejeu des relevés Backblaze dans Kafka")
    parser.add_argument("--fichiers", required=True,
                        help='CSV journaliers, ex. "$HOME/data/backblaze/data_Q2_2026/2026-04-*.csv"')
    parser.add_argument("--modele", default="ST12000NM0008",
                        help='modèle de disque à rejouer ("" : tous les modèles)')
    parser.add_argument("--intervalle", type=float, default=10,
                        help="secondes entre deux jours de relevés (0 : sans attente)")
    parser.add_argument("--kafka", metavar="SERVEUR", help="adresse du broker Kafka, ex. localhost:9092")
    parser.add_argument("--topic", default="servers-smart", help="topic Kafka")
    parser.add_argument("--sortie", help="fichier JSON Lines de sortie (test sans Kafka)")
    args = parser.parse_args()
    if not args.kafka and not args.sortie:
        parser.error("indiquer --kafka et/ou --sortie")
    return args


def main():
    args = lire_arguments()
    # Les noms de fichiers sont des dates (AAAA-MM-JJ.csv) : le tri suit l'ordre chronologique
    fichiers = sorted(glob.glob(os.path.expanduser(args.fichiers)), key=os.path.basename)
    if not fichiers:
        sys.exit(f"aucun fichier trouvé pour {args.fichiers}")
    print(f"{len(fichiers)} jours à rejouer, modèle {args.modele or 'tous'}")

    producteur = creer_producteur(args.kafka) if args.kafka else None
    fichier = open(args.sortie, "w", encoding="utf-8") if args.sortie else None
    total = 0

    try:
        for numero, chemin in enumerate(fichiers, start=1):
            debut = time.time()
            jour = lire_jour(chemin, args.modele)
            for ligne in jour.itertuples(index=False):
                m = message(ligne)
                if producteur:
                    # clé = device_id : les relevés d'un disque restent dans la même partition, dans l'ordre
                    producteur.send(args.topic, key=m["device_id"], value=m)
                if fichier:
                    fichier.write(json.dumps(m, ensure_ascii=False) + "\n")
            if producteur:
                producteur.flush()
            total += len(jour)
            print(f"{os.path.basename(chemin)[:10]} : {len(jour)} disques, "
                  f"{int(jour['failure'].sum())} panne(s), {total} messages au total")

            attente = args.intervalle - (time.time() - debut)
            if attente > 0 and numero < len(fichiers):
                time.sleep(attente)
    except KeyboardInterrupt:
        print("\narrêt demandé")
    finally:
        if producteur:
            producteur.flush()
            producteur.close()
        if fichier:
            fichier.close()

    print(f"{total} messages produits")


if __name__ == "__main__":
    main()
