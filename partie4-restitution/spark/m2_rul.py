"""
SCRUM-53 — M2 : comparer 3 modèles de durée de vie restante (RUL) avec Spark MLlib.

Cible : rul_plafonne (SCRUM-40), le nombre de jours restants avant la panne, plafonné.
Variables : features.py (compteurs SMART du jour, moyenne et hausse sur 7 jours, âge, température).

Modèles comparés :
  - Régression linéaire        référence simple, rapide, explicable
  - Forêt aléatoire            arbres en parallèle, robuste aux valeurs extrêmes
  - Gradient boosting (GBT)    arbres en série, chacun corrige les erreurs du précédent

Méthode :
  - séparation entraînement / test PAR DISQUE (un disque est entièrement dans l'un ou l'autre),
    sinon le modèle verrait les jours voisins du même disque et le score serait trop optimiste ;
  - rééquilibrage de l'entraînement : toutes les lignes des disques tombés en panne,
    et un échantillon des disques sains (--ratio-sains fois plus de lignes) ;
  - critère de choix : MAE sur les disques tombés en panne (erreur moyenne en jours là où
    l'alerte compte), puis RMSE en cas d'égalité.

Sorties :
  - meilleur modèle (PipelineModel Spark)    --sortie-modele   (+ "<sortie-modele>_meta" en JSON)
  - prédictions du jeu de test               --sortie-predictions  (entrée de seuil_alerte.py)
  - comparaison dans InfluxDB                measurements m2_comparaison et m2_retenu

Exemple (cluster) :
  spark-submit --master spark://spark-master:7077 m2_rul.py --influx-token <token>
Exemple (local) :
  spark-submit m2_rul.py --entree ../out/smart_rul --sortie-modele ../out/models/m2_rul \
      --sortie-predictions ../out/m2_predictions_test --no-influx
"""

import argparse
import json
import time as chrono

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from commun import HDFS, lire, session
from features import FENETRE, construire_features
from influx import ajouter_options_influx, envoyer, ligne, maintenant

CIBLE = "rul_plafonne"


def modeles(seed: int) -> dict:
    commun = {"featuresCol": "features", "labelCol": CIBLE, "predictionCol": "prediction"}
    return {
        "Régression linéaire": LinearRegression(regParam=0.1, elasticNetParam=0.0, **commun),
        "Forêt aléatoire": RandomForestRegressor(numTrees=100, maxDepth=8, minInstancesPerNode=5,
                                                 seed=seed, **commun),
        "Gradient boosting (GBT)": GBTRegressor(maxIter=60, maxDepth=5, stepSize=0.1, seed=seed, **commun),
    }


def separer_par_disque(df: DataFrame, part_test: float):
    seau = F.abs(F.hash("device_id")) % 100
    return df.where(seau >= int(part_test * 100)), df.where(seau < int(part_test * 100))


def reequilibrer(train: DataFrame, ratio_sains: float, seed: int) -> DataFrame:
    panne = train.where("date_panne IS NOT NULL")
    sains = train.where("date_panne IS NULL")
    n_panne, n_sains = panne.count(), sains.count()
    if n_panne == 0:
        raise SystemExit("Aucun disque tombé en panne dans l'entraînement : impossible d'apprendre la RUL")
    fraction = min(1.0, ratio_sains * n_panne / max(n_sains, 1))
    print(f"entraînement : {n_panne} lignes de disques en panne, "
          f"{n_sains} lignes saines échantillonnées à {fraction:.1%}")
    return panne.unionByName(sains.sample(False, fraction, seed))


def evaluer(pred: DataFrame) -> dict:
    erreur = F.abs(F.col("rul_predit") - F.col(CIBLE))
    m = pred.agg(
        F.avg(F.when(F.col("date_panne").isNotNull(), erreur)).alias("mae_panne"),
        F.avg(F.when(F.col("rul_jours") <= 7, erreur)).alias("mae_7j"),
    ).first().asDict()
    for metrique in ("rmse", "mae", "r2"):
        m[metrique] = RegressionEvaluator(labelCol=CIBLE, predictionCol="rul_predit",
                                          metricName=metrique).evaluate(pred)
    return {k: (round(v, 3) if v is not None else None) for k, v in m.items()}


def comparer(train: DataFrame, test: DataFrame, variables: list, plafond: int, seed: int):
    assembleur = VectorAssembler(inputCols=variables, outputCol="features_brutes", handleInvalid="keep")
    normaliseur = StandardScaler(inputCol="features_brutes", outputCol="features", withMean=True, withStd=True)
    resultats, ajustes = [], {}
    for nom, estimateur in modeles(seed).items():
        debut = chrono.time()
        modele = Pipeline(stages=[assembleur, normaliseur, estimateur]).fit(train)
        duree = round(chrono.time() - debut, 1)
        pred = (modele.transform(test)
                .withColumn("rul_predit", F.least(F.greatest(F.col("prediction"), F.lit(0.0)), F.lit(float(plafond)))))
        scores = evaluer(pred)
        print(f"{nom:<26} MAE panne {scores['mae_panne']} j | MAE {scores['mae']} j | "
              f"RMSE {scores['rmse']} j | R² {scores['r2']} | {duree} s")
        resultats.append({"modele": nom, **scores, "duree_s": duree})
        ajustes[nom] = (modele, pred)
    meilleur = min(resultats, key=lambda r: (r["mae_panne"] if r["mae_panne"] is not None else 1e9, r["rmse"]))
    return resultats, meilleur["modele"], ajustes


def vers_lignes(resultats: list, retenu: str) -> list:
    t = maintenant()
    lignes = []
    for r in resultats:
        champs = {k: v for k, v in r.items() if k != "modele"}
        champs["retenu"] = int(r["modele"] == retenu)
        lignes.append(ligne("m2_comparaison", {"modele": r["modele"]}, champs, t))
        if r["modele"] == retenu:
            lignes.append(ligne("m2_retenu", {"modele": r["modele"]},
                                {k: r[k] for k in ("mae_panne", "mae_7j", "mae", "rmse", "r2")}, t))
    return lignes


def lire_arguments():
    parser = argparse.ArgumentParser(description="SCRUM-53 : M2, comparaison de 3 modèles RUL")
    parser.add_argument("--entree", default=f"{HDFS}/data/smart/rul", help="sortie de rul_label.py")
    parser.add_argument("--format", choices=["parquet", "csv", "json"], default="parquet")
    parser.add_argument("--sortie-modele", default=f"{HDFS}/models/m2_rul")
    parser.add_argument("--sortie-predictions", default=f"{HDFS}/data/smart/m2_predictions_test")
    parser.add_argument("--part-test", type=float, default=0.2, help="part des disques gardés pour le test")
    parser.add_argument("--ratio-sains", type=float, default=3.0,
                        help="lignes saines gardées par ligne de disque en panne dans l'entraînement")
    parser.add_argument("--seed", type=int, default=42)
    ajouter_options_influx(parser)
    return parser.parse_args()


def main():
    args = lire_arguments()
    spark = session("SCRUM-53-m2-rul")

    donnees = lire(spark, args.entree, args.format)
    if CIBLE not in donnees.columns:
        raise SystemExit("Colonne rul_plafonne absente : lancer d'abord rul_label.py (SCRUM-40)")
    donnees, variables = construire_features(donnees)
    donnees = donnees.where(F.col(CIBLE).isNotNull()).cache()
    plafond = int(donnees.agg(F.max(CIBLE)).first()[0])

    train, test = separer_par_disque(donnees, args.part_test)
    train = reequilibrer(train, args.ratio_sains, args.seed).cache()
    print(f"variables ({len(variables)}) : {', '.join(variables)}")
    print(f"plafond RUL : {plafond} jours | test : {test.select('device_id').distinct().count()} disques")

    resultats, retenu, ajustes = comparer(train, test, variables, plafond, args.seed)
    print("\n---- Comparaison M2 (jeu de test, en jours) ----")
    print(f"{'modèle':<26}{'MAE panne':>10}{'MAE ≤7 j':>10}{'MAE':>8}{'RMSE':>8}{'R²':>8}{'durée s':>9}")
    for r in sorted(resultats, key=lambda r: r["mae_panne"] if r["mae_panne"] is not None else 1e9):
        print(f"{r['modele']:<26}{r['mae_panne']!s:>10}{r['mae_7j']!s:>10}{r['mae']!s:>8}"
              f"{r['rmse']!s:>8}{r['r2']!s:>8}{r['duree_s']!s:>9}")
    print(f"modèle retenu : {retenu}")

    modele, pred = ajustes[retenu]
    modele.write().overwrite().save(args.sortie_modele)
    meta = {"modele": retenu, "variables": variables, "fenetre_jours": FENETRE, "plafond_jours": plafond,
            "date_entrainement": maintenant().isoformat(), "comparaison": resultats}
    spark.createDataFrame([(json.dumps(meta, ensure_ascii=False),)], ["value"]) \
        .coalesce(1).write.mode("overwrite").text(args.sortie_modele + "_meta")
    (pred.select("device_id", "date", *[c for c in ("model",) if c in pred.columns],
                 "label", "date_panne", "rul_jours", CIBLE, "rul_predit")
         .write.mode("overwrite").parquet(args.sortie_predictions))
    print(f"modèle -> {args.sortie_modele} | prédictions de test -> {args.sortie_predictions}")

    envoyer(vers_lignes(resultats, retenu), args)
    spark.stop()


if __name__ == "__main__":
    main()
