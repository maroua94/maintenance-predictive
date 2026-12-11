"""
M1 dans le pipeline temps réel (SCRUM-63).

Pour chaque lot de relevés SMART reçus dans Kafka (topic servers-smart) :
1. on ajoute les 7 relevés précédents de chaque disque, gardés d'un lot à l'autre ;
2. on nettoie et on calcule les 11 variables exactement comme à l'entraînement ;
3. predicteur_m1 donne la probabilité de panne et, pour les alertes seulement,
   les 3 causes principales (SHAP) ;
4. les résultats sont écrits dans InfluxDB (measurement predictions_panne).

Branché dans partie1-infra/streaming/pipeline_streaming.py avec l'option --m1.
L'historique est gardé en mémoire : après un redémarrage, les variations sur
7 jours valent 0 pendant les 7 premiers relevés de chaque disque, comme pour
les premiers jours d'un disque à l'entraînement.
"""

import json
import os
import time

from pyspark import SparkFiles
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

MODELE_M1 = "modele_m1.json"
SMART = ["smart_5_raw", "smart_9_raw", "smart_187_raw",
         "smart_194_raw", "smart_197_raw", "smart_198_raw"]
COMPTEURS = ["smart_5_raw", "smart_187_raw", "smart_197_raw", "smart_198_raw"]
HISTORIQUE = 7   # relevés gardés par disque, pour les variations sur 7 relevés

RESULTAT = StructType([
    StructField("proba", DoubleType()),
    StructField("alerte", IntegerType()),
    StructField("top_causes", StringType()),
])

_predicteur = None


def predire(*valeurs):
    """Exécutée sur les workers : le modèle est chargé une seule fois par processus."""
    global _predicteur
    if _predicteur is None:
        from predicteur_m1 import PredicteurM1
        _predicteur = PredicteurM1(SparkFiles.get(MODELE_M1))
    x = list(valeurs)
    proba = _predicteur.proba(x)
    alerte = int(proba >= _predicteur.seuil)
    return proba, alerte, _predicteur.top_causes(x) if alerte else None


def releves(lot):
    """Messages servers-smart -> une ligne par disque et par jour, valeurs hors plage à null."""
    def borner(c):
        valide = F.col(c) >= 0
        if c == "smart_194_raw":
            valide = valide & (F.col(c) <= 80)   # température en °C
        return F.when(valide, F.col(c)).alias(c)

    return lot.select(
        "device_id",
        F.to_date("event_time").alias("date"),
        F.col("meta")["model"].alias("model"),
        *[F.col("metrics")[c].alias(c) for c in SMART],
    ).select("device_id", "date", "model", *[borner(c) for c in SMART])


def ajouter_variables(df):
    """Mêmes calculs que nettoyage_smart.py et les notebooks M1."""
    passe = Window.partitionBy("device_id").orderBy("date")
    for c in SMART:
        # Valeur manquante : dernière valeur connue du disque
        df = df.withColumn(c, F.last(c, ignorenulls=True).over(
            passe.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
    for c in COMPTEURS:
        df = df.withColumn(f"{c}_var7", F.coalesce(F.col(c) - F.lag(c, 7).over(passe), F.lit(0.0)))
    return df.withColumn("smart_194_moy7", F.avg("smart_194_raw").over(passe.rowsBetween(-6, 0)))


class TraitementM1:
    """Traite chaque lot (foreachBatch) et garde l'historique des disques sur le driver."""

    def __init__(self, args, variables):
        self.args = args
        self.variables = variables
        self.historique = None

    def __call__(self, lot, numero):
        from influx import envoyer, ligne, minuit

        nouveaux = releves(lot).withColumn("nouveau", F.lit(1))
        if nouveaux.isEmpty():
            return
        tout = nouveaux
        if self.historique is not None:
            tout = self.historique.withColumn("nouveau", F.lit(0)).unionByName(nouveaux)
        tout = ajouter_variables(tout.dropDuplicates(["device_id", "date"])).cache()

        predire_udf = F.udf(predire, RESULTAT)
        resultats = (
            tout.filter(F.col("nouveau") == 1)
            .withColumn("r", predire_udf(*[F.col(v) for v in self.variables]))
            .select("device_id", "date", "model", "r.*")
            .collect()
        )

        # On ne garde que les 7 derniers relevés (nettoyés) de chaque disque
        recents = Window.partitionBy("device_id").orderBy(F.col("date").desc())
        historique = (
            tout.select("device_id", "date", "model", *SMART)
            .withColumn("rang", F.row_number().over(recents))
            .filter(F.col("rang") <= HISTORIQUE)
            .drop("rang")
            .localCheckpoint()
        )
        tout.unpersist()
        if self.historique is not None:
            self.historique.unpersist()
        self.historique = historique

        detecte_a = int(time.time())
        lignes = [ligne("predictions_panne", {"device_id": r["device_id"], "model": r["model"]},
                        {"proba_panne_7j": r["proba"], "alerte": r["alerte"],
                         "explication": f"Causes principales : {r['top_causes']}" if r["top_causes"] else None,
                         "detecte_a": detecte_a},
                        minuit(r["date"]))
                  for r in resultats]
        print(f"M1, lot {numero} : {len(resultats)} relevés, {sum(r['alerte'] for r in resultats)} alertes",
              flush=True)
        envoyer(lignes, self.args)


def demarrer_m1(spark, messages, args):
    chemin = os.path.join(args.code_m1, MODELE_M1)
    with open(chemin, encoding="utf-8") as fichier:
        variables = json.load(fichier)["variables"]
    # predire() est définie dans ce module : les workers en ont besoin, comme de predicteur_m1
    spark.sparkContext.addPyFile(os.path.join(args.code_m1, "m1_streaming.py"))
    spark.sparkContext.addPyFile(os.path.join(args.code_m1, "predicteur_m1.py"))
    spark.sparkContext.addFile(chemin)
    return (
        messages.filter((F.col("source") == "backblaze") & (F.col("type") == "smart"))
        .writeStream
        .option("checkpointLocation", args.checkpoint_m1)
        .foreachBatch(TraitementM1(args, variables))
        .trigger(processingTime="10 seconds")
        .start()
    )
