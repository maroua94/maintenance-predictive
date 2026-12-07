"""
SCRUM-67 — M2 branché dans le job Spark Streaming (partie1-infra/streaming/pipeline_streaming.py --m2).

Pour chaque lot de relevés SMART reçus de Kafka (topic servers-smart, toutes les 10 s) :
  1. relit dans HDFS les 7 jours précédents des mêmes disques (sortie du job : /data/stream/messages),
     car les variables de M2 sont des moyennes et des hausses sur 7 relevés ;
  2. calcule les variables (features.py) et prédit la RUL avec le modèle retenu (m2_rul.py) ;
  3. applique le seuil d'alerte (seuil_alerte.py) et explique chaque alerte (predire_rul.expliquer) ;
  4. écrit dans InfluxDB : predictions_rul (un point par disque et par jour, avec detecte_a =
     heure du calcul, pour mesurer le délai des alertes e-mail) et alertes_jour (totaux par jour).

Le modèle et le seuil sont lus dans HDFS (publiés par scripts/entrainer_m2.sh). S'ils sont absents,
M2 est désactivé avec un message et le reste du pipeline continue.
"""

import time
import traceback
from datetime import timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from commun import ATTRIBUTS_SMART, HDFS, normaliser
from features import FENETRE
from influx import envoyer, ligne, minuit
from predire_rul import expliquer, lignes_predictions, lire_json, predire

COLONNES = ["device_id", "date", "label", "model", *ATTRIBUTS_SMART]


def ajouter_options_m2(parser) -> None:
    parser.add_argument("--modele-m2", default=f"{HDFS}/models/m2_rul", help="modèle publié par entrainer_m2.sh")
    parser.add_argument("--seuil-m2", default=f"{HDFS}/models/seuil_alerte", help="seuil publié par entrainer_m2.sh")
    parser.add_argument("--checkpoint-m2", default=f"{HDFS}/checkpoints/m2")


def _selection(df: DataFrame) -> DataFrame:
    return df.select(*[c for c in COLONNES if c in df.columns])


def lire_historique(spark, chemin: str, debut, fin):
    """Relevés SMART déjà écrits par le job dans HDFS entre debut et fin (None s'il n'y en a pas)."""
    try:
        h = spark.read.parquet(chemin)
    except Exception:  # dossier pas encore créé au tout premier lot
        return None
    if "type" not in h.columns or "jour" not in h.columns:
        return None
    return _selection(normaliser(h.where((F.col("type") == "smart") & F.col("jour").between(debut, fin))))


class TraitementM2:
    """Appelé par foreachBatch : un lot de messages SMART -> prédictions dans InfluxDB."""

    def __init__(self, spark, args, modele=None):
        if modele is None:
            from pyspark.ml import PipelineModel  # demande numpy dans le conteneur du driver
            modele = PipelineModel.load(args.modele_m2)
        self.spark, self.args, self.modele = spark, args, modele
        self.plafond = int(lire_json(spark, args.modele_m2 + "_meta")["plafond_jours"])
        self.seuil = int(lire_json(spark, args.seuil_m2)["seuil_jours"])
        self.totaux = {}  # jour -> [disques suivis, disques en alerte], cumulés d'un lot à l'autre

    def predictions(self, lot: DataFrame) -> DataFrame:
        lot = _selection(normaliser(lot)).dropDuplicates(["device_id", "date"]).cache()
        debut, fin = lot.agg(F.min("date"), F.max("date")).first()
        cles = lot.select("device_id", "date")
        historique = lire_historique(self.spark, self.args.hdfs, debut - timedelta(days=FENETRE + 1), fin)
        donnees = lot
        if historique is not None:
            historique = historique.join(cles.select("device_id").distinct(), "device_id")
            donnees = lot.unionByName(historique, allowMissingColumns=True).dropDuplicates(["device_id", "date"])
        # Les variables sont calculées sur l'historique, mais on ne garde que les relevés du lot
        return expliquer(predire(donnees, self.modele, self.plafond, self.seuil).join(cles, ["device_id", "date"]))

    def lignes(self, pred: DataFrame, detecte_a: int) -> list:
        lignes = lignes_predictions(pred, detecte_a)
        for r in pred.groupBy("date").agg(F.countDistinct("device_id").alias("n"),
                                          F.sum("alerte").alias("a")).collect():
            total = self.totaux.setdefault(r["date"], [0, 0])
            total[0] += r["n"]
            total[1] += int(r["a"])
            lignes.append(ligne("alertes_jour", {}, {"nb_disques": total[0], "nb_alertes": total[1]},
                                minuit(r["date"])))
        return lignes

    def __call__(self, lot: DataFrame, numero: int) -> None:
        if lot.isEmpty():
            return
        detecte_a = int(time.time())
        try:
            pred = self.predictions(lot).cache()
            lignes = self.lignes(pred, detecte_a)
            alertes = pred.where("alerte = 1").count()
            print(f"M2, lot {numero} : {pred.count()} disques, {alertes} en alerte "
                  f"({len(lignes)} points, {int(time.time()) - detecte_a} s)")
            envoyer(lignes, self.args)
        except Exception:  # une erreur sur un lot ne doit pas arrêter tout le pipeline
            print(f"M2, lot {numero} : erreur, lot ignoré")
            traceback.print_exc()


def demarrer_m2(spark, messages: DataFrame, args):
    try:
        traitement = TraitementM2(spark, args)
    except Exception as e:
        print(f"M2 désactivé : modèle ou seuil introuvable dans HDFS ({type(e).__name__}). "
              "Lancer partie4-restitution/scripts/entrainer_m2.sh puis redémarrer le conteneur streaming.")
        return None
    print(f"M2 actif : alerte si RUL prédite <= {traitement.seuil} j (plafond {traitement.plafond} j)")
    return (
        messages.filter(F.col("type") == "smart").writeStream
        .outputMode("append")
        .option("checkpointLocation", args.checkpoint_m2)
        .foreachBatch(traitement)
        .trigger(processingTime="10 seconds")
        .start()
    )
