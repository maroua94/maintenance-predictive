"""
SCRUM-54 — Régler le seuil d'alerte.

Règle d'alerte : un disque est en alerte un jour donné si la RUL prédite par M2 est
<= seuil (en jours). On cherche le seuil qui détecte le mieux les disques qui vont tomber
en panne dans l'horizon (--horizon, 7 jours = l'étiquette « panne dans 7 jours » de la partie 2).

Pour chaque seuil de --seuil-min à --seuil-max, sur les prédictions du jeu de test (m2_rul.py) :
  par jour-disque : précision, rappel, F1, F2 (vrai positif = alerte ET panne dans l'horizon)
  par disque      : % de disques en panne détectés dans l'horizon,
                    % de disques sains ayant eu au moins une fausse alerte,
                    anticipation médiane (jours entre la première alerte et la panne)

Choix : le seuil qui maximise --critere (F2 par défaut : le rappel compte double, car rater
une panne coûte plus cher qu'une fausse alerte). À égalité, le plus petit seuil.

Sorties : seuil retenu en JSON (--sortie, lu par predire_rul.py) et InfluxDB
          (measurements seuil_alerte = courbe, seuil_choisi = valeur retenue).

Exemple (cluster) :
  spark-submit --master spark://spark-master:7077 seuil_alerte.py --influx-token <token>
"""

import argparse
import json

from pyspark.sql import DataFrame, SparkSession

from commun import HDFS, session
from influx import ajouter_options_influx, envoyer, ligne, maintenant

CRITERES = ("f2", "f1", "rappel", "precision")


def compter_par_seuil(spark: SparkSession, pred: DataFrame, horizon: int, seuils: list) -> list:
    pred.createOrReplaceTempView("pred")
    spark.createDataFrame([(s,) for s in seuils], "seuil INT").createOrReplaceTempView("seuils")
    par_jour = spark.sql(f"""
        WITH p AS (
          SELECT *, CASE WHEN rul_jours IS NOT NULL AND rul_jours <= {horizon} THEN 1 ELSE 0 END AS positif
          FROM pred)
        SELECT s.seuil,
               SUM(CASE WHEN p.rul_predit <= s.seuil AND p.positif = 1 THEN 1 ELSE 0 END) AS vp,
               SUM(CASE WHEN p.rul_predit <= s.seuil AND p.positif = 0 THEN 1 ELSE 0 END) AS fp,
               SUM(CASE WHEN p.rul_predit >  s.seuil AND p.positif = 1 THEN 1 ELSE 0 END) AS fn
        FROM p CROSS JOIN seuils s GROUP BY s.seuil""")
    par_disque = spark.sql(f"""
        WITH d AS (
          SELECT s.seuil, p.device_id,
                 MAX(CASE WHEN p.date_panne IS NOT NULL THEN 1 ELSE 0 END)                        AS en_panne,
                 MAX(CASE WHEN p.rul_predit <= s.seuil
                           AND p.rul_jours BETWEEN 0 AND {horizon} THEN 1 ELSE 0 END)             AS detecte,
                 MAX(CASE WHEN p.rul_predit <= s.seuil THEN 1 ELSE 0 END)                         AS alerte,
                 MAX(CASE WHEN p.rul_predit <= s.seuil THEN p.rul_jours END)                      AS anticipation
          FROM pred p CROSS JOIN seuils s GROUP BY s.seuil, p.device_id)
        SELECT seuil,
               SUM(en_panne)                                              AS disques_panne,
               SUM(CASE WHEN en_panne = 1 THEN detecte ELSE 0 END)        AS disques_detectes,
               SUM(1 - en_panne)                                          AS disques_sains,
               SUM(CASE WHEN en_panne = 0 THEN alerte ELSE 0 END)         AS disques_sains_alertes,
               PERCENTILE_APPROX(CASE WHEN en_panne = 1 AND detecte = 1 THEN anticipation END, 0.5)
                                                                          AS anticipation_mediane_jours
        FROM d GROUP BY seuil""")
    lignes = par_jour.join(par_disque, "seuil").orderBy("seuil").collect()
    return [r.asDict() for r in lignes]


def _div(a, b):
    return a / b if b else 0.0


def metriques(compte: dict) -> dict:
    vp, fp, fn = compte["vp"], compte["fp"], compte["fn"]
    precision, rappel = _div(vp, vp + fp), _div(vp, vp + fn)
    return {
        "seuil": compte["seuil"],
        "precision": round(100 * precision, 1),
        "rappel": round(100 * rappel, 1),
        "f1": round(100 * _div(2 * precision * rappel, precision + rappel), 1),
        "f2": round(100 * _div(5 * precision * rappel, 4 * precision + rappel), 1),
        "detection_pct": round(100 * _div(compte["disques_detectes"], compte["disques_panne"]), 1),
        "fausses_alertes_pct": round(100 * _div(compte["disques_sains_alertes"], compte["disques_sains"]), 1),
        "anticipation_mediane_jours": compte["anticipation_mediane_jours"],
    }


def choisir(courbe: list, critere: str) -> dict:
    return max(courbe, key=lambda m: (m[critere], -m["seuil"]))


def vers_lignes(courbe: list, choix: dict, horizon: int, critere: str) -> list:
    t = maintenant()
    lignes = [ligne("seuil_alerte", {"seuil": m["seuil"]},
                    {k: v for k, v in m.items() if k != "seuil"}, t) for m in courbe]
    lignes.append(ligne("seuil_choisi", {"critere": critere},
                        {"seuil_jours": int(choix["seuil"]), "horizon_jours": horizon,
                         **{k: v for k, v in choix.items() if k != "seuil"}}, t))
    return lignes


def lire_arguments():
    parser = argparse.ArgumentParser(description="SCRUM-54 : réglage du seuil d'alerte")
    parser.add_argument("--predictions", default=f"{HDFS}/data/smart/m2_predictions_test",
                        help="prédictions du jeu de test écrites par m2_rul.py")
    parser.add_argument("--horizon", type=int, default=7, help="une panne dans ce nombre de jours doit être signalée")
    parser.add_argument("--seuil-min", type=int, default=1)
    parser.add_argument("--seuil-max", type=int, default=30)
    parser.add_argument("--critere", choices=CRITERES, default="f2")
    parser.add_argument("--sortie", default=f"{HDFS}/models/seuil_alerte", help="seuil retenu (JSON)")
    ajouter_options_influx(parser)
    return parser.parse_args()


def main():
    args = lire_arguments()
    spark = session("SCRUM-54-seuil-alerte")

    pred = spark.read.parquet(args.predictions)
    comptes = compter_par_seuil(spark, pred, args.horizon, list(range(args.seuil_min, args.seuil_max + 1)))
    courbe = [metriques(c) for c in comptes]
    choix = choisir(courbe, args.critere)

    print(f"---- Seuils (horizon {args.horizon} j, en %) ----")
    print(f"{'seuil':>6}{'précision':>11}{'rappel':>8}{'F1':>7}{'F2':>7}{'détectés':>10}"
          f"{'fausses al.':>13}{'anticip. j':>12}")
    for m in courbe:
        marque = "  <- retenu" if m is choix else ""
        print(f"{m['seuil']:>6}{m['precision']:>11}{m['rappel']:>8}{m['f1']:>7}{m['f2']:>7}"
              f"{m['detection_pct']:>10}{m['fausses_alertes_pct']:>13}{m['anticipation_mediane_jours']!s:>12}{marque}")

    resultat = {"seuil_jours": int(choix["seuil"]), "horizon_jours": args.horizon, "critere": args.critere,
                **{k: v for k, v in choix.items() if k != "seuil"}, "date": maintenant().isoformat()}
    spark.createDataFrame([(json.dumps(resultat, ensure_ascii=False),)], ["value"]) \
        .coalesce(1).write.mode("overwrite").text(args.sortie)
    print(f"\nseuil retenu : alerte si RUL prédite <= {resultat['seuil_jours']} jours -> {args.sortie}")

    envoyer(vers_lignes(courbe, choix, args.horizon, args.critere), args)
    spark.stop()


if __name__ == "__main__":
    main()
