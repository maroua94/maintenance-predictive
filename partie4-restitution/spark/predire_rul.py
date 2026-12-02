"""
Prédiction M2 + alerte, pour alimenter le dashboard (SCRUM-54 / SCRUM-55).

Applique le modèle retenu par m2_rul.py et le seuil retenu par seuil_alerte.py aux relevés
SMART, puis écrit dans InfluxDB :
  alertes_jour     par jour : disques suivis, disques en alerte
  predictions_rul  pour chaque disque, au dernier jour des données : RUL prédite et alerte (0/1)

La fonction predire() est réutilisable telle quelle par le job Spark Streaming (S4).

Exemple (cluster) :
  spark-submit --master spark://spark-master:7077 predire_rul.py --influx-token <token>
"""

import argparse
import json

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from commun import HDFS, lire, session
from features import construire_features
from influx import ajouter_options_influx, envoyer, ligne, minuit


def lire_json(spark: SparkSession, chemin: str) -> dict:
    return json.loads(spark.read.text(chemin).first().value)


def predire(df: DataFrame, modele: PipelineModel, plafond: int, seuil: int) -> DataFrame:
    """Relevés SMART (format commun) -> mêmes lignes + rul_predit et alerte."""
    df, _ = construire_features(df)
    return (modele.transform(df)
            .withColumn("rul_predit", F.round(F.least(F.greatest("prediction", F.lit(0.0)),
                                                      F.lit(float(plafond))), 1))
            .withColumn("alerte", (F.col("rul_predit") <= seuil).cast("int")))


def vers_lignes(pred: DataFrame) -> list:
    lignes = []
    for r in pred.groupBy("date").agg(F.countDistinct("device_id").alias("nb_disques"),
                                      F.sum("alerte").alias("nb_alertes")).collect():
        lignes.append(ligne("alertes_jour", {}, {"nb_disques": r.nb_disques, "nb_alertes": int(r.nb_alertes)},
                            minuit(r.date)))
    dernier = pred.agg(F.max("date")).first()[0]
    colonnes = ["device_id", "rul_predit", "alerte"] + (["model"] if "model" in pred.columns else [])
    for r in pred.where(F.col("date") == dernier).select(*colonnes).collect():
        d = r.asDict()
        lignes.append(ligne("predictions_rul", {"device_id": d["device_id"], "model": d.get("model")},
                            {"rul_predit": float(d["rul_predit"]), "alerte": int(d["alerte"])}, minuit(dernier)))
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
    (pred.where((F.col("date") == dernier) & (F.col("alerte") == 1))
         .select("device_id", "rul_predit").orderBy("rul_predit").show(10, truncate=False))
    if args.sortie:
        pred.select("device_id", "date", "rul_predit", "alerte").write.mode("overwrite").parquet(args.sortie)

    envoyer(vers_lignes(pred), args)
    spark.stop()


if __name__ == "__main__":
    main()
