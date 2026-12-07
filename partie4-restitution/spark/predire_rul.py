"""
Prédiction M2 + alerte, pour alimenter le dashboard (SCRUM-54 / SCRUM-55).

Applique le modèle retenu par m2_rul.py et le seuil retenu par seuil_alerte.py aux relevés
SMART, puis écrit dans InfluxDB :
  alertes_jour     par jour : disques suivis, disques en alerte
  predictions_rul  pour chaque disque, au dernier jour des données : RUL prédite, alerte (0/1),
                   explication (pour les disques en alerte) et detecte_a (heure du calcul)

predire() et expliquer() sont réutilisées par le job Spark Streaming (m2_streaming.py, SCRUM-67).

Exemple (cluster) :
  spark-submit --master spark://spark-master:7077 predire_rul.py --influx-token <token>
"""

import argparse
import json
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from commun import HDFS, lire, session
from features import FENETRE, construire_features
from influx import ajouter_options_influx, envoyer, ligne, minuit

# Compteurs d'erreurs SMART expliqués dans les alertes (variables de features.py)
CAUSES = {
    "smart_5": "secteurs réalloués",
    "smart_187": "erreurs non corrigibles",
    "smart_197": "secteurs en attente",
    "smart_198": "secteurs non corrigibles",
}
SANS_CAUSE = "aucun compteur d'erreurs SMART non nul : RUL basse surtout liée à l'âge du disque"


def lire_json(spark: SparkSession, chemin: str) -> dict:
    return json.loads(spark.read.text(chemin).first().value)


def predire(df: DataFrame, modele, plafond: int, seuil: int) -> DataFrame:
    """Relevés SMART (format commun) -> mêmes lignes + variables, rul_predit et alerte."""
    df, _ = construire_features(df)
    return (modele.transform(df)
            .withColumn("rul_predit", F.round(F.least(F.greatest("prediction", F.lit(0.0)),
                                                      F.lit(float(plafond))), 1))
            .withColumn("alerte", (F.col("rul_predit") <= seuil).cast("int")))


def expliquer(pred: DataFrame, nb_causes: int = 3) -> DataFrame:
    """Ajoute « explication » aux disques en alerte : les compteurs d'erreurs non nuls,
    du plus en hausse sur 7 jours au moins en hausse, ex. « secteurs réalloués : 128 (+96 en 7 j) »."""
    presents = [b for b in CAUSES if b in pred.columns and f"{b}_hausse{FENETRE}" in pred.columns]
    if not presents:
        return pred.withColumn("explication", F.lit(None).cast("string"))
    # Tri croissant de sort_array sur (-hausse, -valeur) = plus forte hausse en premier
    causes = F.array(*[F.struct(
        (-F.col(f"{b}_hausse{FENETRE}")).alias("cle1"), (-F.col(b)).alias("cle2"),
        F.lit(CAUSES[b]).alias("libelle"),
        F.col(b).cast("long").alias("valeur"), F.col(f"{b}_hausse{FENETRE}").cast("long").alias("hausse"))
        for b in presents])
    non_nulles = F.slice(F.sort_array(F.filter(causes, lambda c: c["valeur"] > 0)), 1, nb_causes)
    texte = F.array_join(F.transform(non_nulles, lambda c: F.format_string(
        "%s : %d (+%d en 7 j)", c["libelle"], c["valeur"], c["hausse"])), " ; ")
    return pred.withColumn("explication", F.when(F.col("alerte") == 1, F.when(F.size(non_nulles) > 0, texte)
                                                 .otherwise(F.lit(SANS_CAUSE))))


def lignes_predictions(pred: DataFrame, detecte_a: int) -> list:
    """Une ligne predictions_rul par disque et par jour présents dans `pred`."""
    colonnes = ["device_id", "date", "rul_predit", "alerte", "explication"] + \
        (["model"] if "model" in pred.columns else [])
    return [ligne("predictions_rul", {"device_id": r["device_id"], "model": r.asDict().get("model")},
                  {"rul_predit": float(r["rul_predit"]), "alerte": int(r["alerte"]),
                   "explication": r["explication"], "detecte_a": detecte_a}, minuit(r["date"]))
            for r in pred.select(*colonnes).collect()]


def vers_lignes(pred: DataFrame) -> list:
    lignes = []
    for r in pred.groupBy("date").agg(F.countDistinct("device_id").alias("nb_disques"),
                                      F.sum("alerte").alias("nb_alertes")).collect():
        lignes.append(ligne("alertes_jour", {}, {"nb_disques": r.nb_disques, "nb_alertes": int(r.nb_alertes)},
                            minuit(r.date)))
    dernier = pred.agg(F.max("date")).first()[0]
    lignes += lignes_predictions(expliquer(pred.where(F.col("date") == dernier)), int(time.time()))
    return lignes


def lire_arguments():
    parser = argparse.ArgumentParser(description="Prédiction M2 et alertes vers InfluxDB")
    parser.add_argument("--entree", default=f"{HDFS}/data/smart/clean", help="relevés SMART nettoyés")
    parser.add_argument("--format", choices=["parquet", "csv", "json"], default="parquet")
    parser.add_argument("--modele", default=f"{HDFS}/models/m2_rul")
    parser.add_argument("--seuil", default=f"{HDFS}/models/seuil_alerte", help="JSON écrit par seuil_alerte.py")
    parser.add_argument("--sortie", help="dossier Parquet où garder aussi les prédictions (facultatif)")
    ajouter_options_influx(parser)
    return parser.parse_args()


def main():
    from pyspark.ml import PipelineModel  # demande numpy : importé seulement ici

    args = lire_arguments()
    spark = session("M2-prediction-alertes")

    meta = lire_json(spark, args.modele + "_meta")
    seuil = int(lire_json(spark, args.seuil)["seuil_jours"])
    modele = PipelineModel.load(args.modele)
    pred = predire(lire(spark, args.entree, args.format), modele, meta["plafond_jours"], seuil).cache()

    dernier = pred.agg(F.max("date")).first()[0]
    resume = pred.where(F.col("date") == dernier).agg(F.count("*").alias("disques"),
                                                      F.sum("alerte").alias("alertes")).first()
    print(f"modèle : {meta['modele']} | seuil : RUL <= {seuil} j | "
          f"{dernier} : {resume.alertes} disques en alerte sur {resume.disques}")
    en_alerte = expliquer(pred.where((F.col("date") == dernier) & (F.col("alerte") == 1)))
    en_alerte.select("device_id", "rul_predit", "explication").orderBy("rul_predit").show(10, truncate=False)
    if args.sortie:
        pred.select("device_id", "date", "rul_predit", "alerte").write.mode("overwrite").parquet(args.sortie)

    envoyer(vers_lignes(pred), args)
    spark.stop()


if __name__ == "__main__":
    main()
