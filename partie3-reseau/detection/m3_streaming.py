"""
M3 dans le pipeline temps réel (SCRUM-60).

Pour chaque lot de relevés SNMP des routeurs (topic network-metrics, type snmp) :
1. les valeurs hors plage sont mises à vide, comme dans nettoyage_reseau.py ;
2. detecteur_m3 traite les relevés un par un, dans l'ordre du temps : il compare
   chaque relevé à la normale récente du routeur (5 minutes) et donne un score
   Isolation Forest ; une alerte est levée après 5 relevés suspects de suite,
   ou tout de suite si une interface est down ou en erreur (règle) ;
3. les résultats sont écrits dans InfluxDB (measurement anomalies_reseau).

Branché dans partie1-infra/streaming/pipeline_streaming.py avec l'option --m3.
Le détecteur garde l'historique de chaque routeur en mémoire : il tourne donc sur
le driver (foreachBatch), ce qui convient au petit nombre de routeurs. Après un
redémarrage, il faut 6 relevés par routeur avant d'avoir de nouveau un score.
"""

import os
import time
from datetime import timezone

from pyspark.sql import functions as F

MODELE_M3 = "modele_m3.json"
NOM_MODELE = "isolation_forest"

# Mêmes plages que partie3-reseau/traitement/nettoyage_reseau.py
BORNES = {
    "cpu_pct": (0, 100),
    "in_mbps": (0, None),
    "out_mbps": (0, None),
    "if_errors": (0, None),
    "if_down": (0, None),
}


def valeur(metrics, nom):
    """Valeur d'une métrique, ou None si elle manque ou sort de sa plage."""
    v = (metrics or {}).get(nom)
    if v is None:
        return None
    bas, haut = BORNES[nom]
    if v < bas or (haut is not None and v > haut):
        return None
    return float(v)


def expliquer(mesures, resultat, persistance):
    """Une phrase pour l'e-mail d'alerte (format InfluxDB v1.1)."""
    raisons = []
    if (mesures.get("if_down") or 0) > 0:
        raisons.append(f"{int(mesures['if_down'])} interface(s) down")
    if (mesures.get("if_errors") or 0) > 0:
        raisons.append(f"{int(mesures['if_errors'])} erreur(s) d'interface")
    if resultat["alerte_modele"]:
        raisons.append(f"CPU ou trafic inhabituel (score {resultat['score']:.2f}) "
                       f"sur {persistance} relevés de suite")
    return "Anomalie réseau : " + ", ".join(raisons) if raisons else None


class TraitementM3:
    """Traite chaque lot (foreachBatch) sur le driver, où le détecteur garde l'historique."""

    def __init__(self, args, chemin):
        from detecteur_m3 import DetecteurM3
        self.args = args
        self.detecteur = DetecteurM3(chemin)
        self.persistance = self.detecteur.modele["persistance"]

    def __call__(self, lot, numero):
        from influx import envoyer, ligne

        # Quelques relevés par routeur et par lot : on peut les ramener sur le driver
        releves = lot.select("source", "device_id", "event_time", "metrics").orderBy("event_time").collect()
        if not releves:
            return

        detecte_a = int(time.time())
        lignes = []
        nb_anomalies = 0
        for r in releves:
            # Le conteneur tourne en UTC : event_time est une heure UTC sans fuseau
            instant = r["event_time"].replace(tzinfo=timezone.utc)
            mesures = {nom: valeur(r["metrics"], nom) for nom in BORNES}
            resultat = self.detecteur.traiter(r["device_id"], instant.timestamp(), mesures)
            nb_anomalies += resultat["anomalie"]
            champs = {
                "score": resultat["score"],
                "anomalie": resultat["anomalie"],
                "explication": expliquer(mesures, resultat, self.persistance) if resultat["anomalie"] else None,
                "detecte_a": detecte_a,
            }
            etiquettes = {"device_id": r["device_id"], "source": r["source"], "modele": NOM_MODELE}
            lignes.append(ligne("anomalies_reseau", etiquettes, champs, instant))

        print(f"M3, lot {numero} : {len(releves)} relevés, {nb_anomalies} anomalies", flush=True)
        envoyer([l for l in lignes if l], self.args)


def demarrer_m3(spark, messages, args):
    chemin = os.path.join(args.code_m3, MODELE_M3)
    return (
        messages.filter(F.col("type") == "snmp")
        .writeStream
        .option("checkpointLocation", args.checkpoint_m3)
        .foreachBatch(TraitementM3(args, chemin))
        .trigger(processingTime="10 seconds")
        .start()
    )