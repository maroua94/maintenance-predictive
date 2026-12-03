"""
Variables d'entrée des modèles de durée de vie restante (M2), calculées par disque.

Pour chaque compteur d'erreurs SMART retenu par la partie 2 (5, 187, 197, 198) :
  - smart_X        valeur du jour (valeur manquante -> 0)
  - smart_X_moy7   moyenne sur les 7 derniers relevés + le jour même
  - smart_X_hausse7 hausse sur la même fenêtre (valeur du jour - minimum de la fenêtre)
Plus le contexte :
  - age_jours      smart_9 (heures de fonctionnement) / 24
  - temperature_c  smart_194 (manquante -> 30 °C, valeur typique des disques sains)

La même fonction sert à l'entraînement (m2_rul.py) et à la prédiction (predire_rul.py) :
les deux voient donc exactement les mêmes variables.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

COMPTEURS = ["smart_5_raw", "smart_187_raw", "smart_197_raw", "smart_198_raw"]
FENETRE = 7
TEMPERATURE_PAR_DEFAUT = 30.0


def construire_features(df: DataFrame, fenetre: int = FENETRE):
    """Renvoie (DataFrame avec les variables, liste des noms de variables)."""
    w = Window.partitionBy("device_id").orderBy("date").rowsBetween(-fenetre, 0)
    noms = []
    for c in COMPTEURS:
        if c not in df.columns:
            continue
        base = c.replace("_raw", "")
        valeur = F.coalesce(F.col(c).cast("double"), F.lit(0.0))
        df = (df.withColumn(base, valeur)
                .withColumn(f"{base}_moy{fenetre}", F.avg(valeur).over(w))
                .withColumn(f"{base}_hausse{fenetre}", valeur - F.min(valeur).over(w)))
        noms += [base, f"{base}_moy{fenetre}", f"{base}_hausse{fenetre}"]
    if "smart_9_raw" in df.columns:
        df = df.withColumn("age_jours", F.coalesce(F.col("smart_9_raw").cast("double") / 24, F.lit(0.0)))
        noms.append("age_jours")
    if "smart_194_raw" in df.columns:
        temperature = F.coalesce(F.col("smart_194_raw").cast("double"), F.lit(TEMPERATURE_PAR_DEFAUT))
        df = df.withColumn("temperature_c", temperature)
        noms.append("temperature_c")
    if not noms:
        raise ValueError("Aucun attribut SMART utilisable (smart_5/187/197/198/9/194_raw)")
    return df, noms
