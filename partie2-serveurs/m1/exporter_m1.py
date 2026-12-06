"""
Export du modèle M1 en JSON pour le streaming (SCRUM-63).

Lit m1_xgboost.joblib (SCRUM-49), écrit les 300 arbres, la marge de départ,
le seuil, les variables et leurs libellés dans modele_m1.json, puis vérifie sur
des lignes réelles que predicteur_m1.py donne les mêmes probabilités et les
mêmes contributions SHAP que xgboost.

Exemple :
    python partie2-serveurs/m1/exporter_m1.py \
        --modele ~/data/backblaze/modeles/m1_xgboost.joblib \
        --verifier ~/data/backblaze/clean
"""

import argparse
import json
import math
import os

import joblib
import numpy as np
import pandas as pd
import xgboost as xgb

from predicteur_m1 import PredicteurM1

LIBELLES = {
    "smart_5_raw": "secteurs réalloués",
    "smart_9_raw": "heures de fonctionnement",
    "smart_187_raw": "erreurs non corrigibles",
    "smart_194_raw": "température",
    "smart_197_raw": "secteurs en attente",
    "smart_198_raw": "secteurs illisibles hors ligne",
    "smart_5_raw_var7": "hausse des secteurs réalloués (7 j)",
    "smart_187_raw_var7": "hausse des erreurs non corrigibles (7 j)",
    "smart_197_raw_var7": "hausse des secteurs en attente (7 j)",
    "smart_198_raw_var7": "hausse des secteurs illisibles (7 j)",
    "smart_194_moy7": "température moyenne (7 j)",
}
COMPTEURS = ["smart_5_raw", "smart_187_raw", "smart_197_raw", "smart_198_raw"]


def exporter(m1, chemin):
    booster = m1["modele"].get_booster()
    contenu = json.loads(booster.save_raw("json"))
    learner = contenu["learner"]
    if learner["objective"]["name"] != "binary:logistic":
        raise SystemExit("objectif non pris en charge : " + learner["objective"]["name"])

    # base_score est une probabilité : on la convertit en marge (log-odds)
    p = float(learner["learner_model_param"]["base_score"])
    arbres = []
    for a in learner["gradient_booster"]["model"]["trees"]:
        arbres.append({
            "gauche": a["left_children"],
            "droite": a["right_children"],
            "variable": a["split_indices"],
            "seuil": a["split_conditions"],
            "defaut_gauche": [bool(d) for d in a["default_left"]],
            "couverture": a["sum_hessian"],
            "valeur": a["split_conditions"],   # pour une feuille, la valeur est rangée ici
        })

    modele = {
        "variables": m1["variables"],
        "libelles": {v: LIBELLES[v] for v in m1["variables"]},
        "seuil": m1["seuil"],
        "marge_base": math.log(p / (1 - p)),
        "arbres": arbres,
    }
    with open(chemin, "w", encoding="utf-8") as fichier:
        json.dump(modele, fichier, ensure_ascii=False)
    print(f"Modèle exporté dans {chemin} : {len(arbres)} arbres, seuil {m1['seuil']}")


def variables(df):
    """Les 11 variables de M1, calculées comme dans les notebooks 02 à 04."""
    df = df.sort_values(["device_id", "date"]).reset_index(drop=True)
    par_disque = df.groupby("device_id", sort=False)
    for c in COMPTEURS:
        df[f"{c}_var7"] = (df[c] - par_disque[c].shift(7)).fillna(0)
    df["smart_194_moy7"] = (par_disque["smart_194_raw"].rolling(7, min_periods=1).mean()
                            .reset_index(level=0, drop=True))
    return df


def verifier(m1, chemin_json, donnees, n_disques):
    df = pd.read_parquet(os.path.expanduser(donnees))
    # Tous les disques en panne (pour avoir des alertes) et quelques disques sains
    en_panne = df.loc[df["label"] == 1, "device_id"].unique()
    sains = pd.Series(df["device_id"].unique()).sample(n_disques, random_state=42)
    df = variables(df[df["device_id"].isin(set(en_panne) | set(sains))])
    X = df[m1["variables"]]

    predicteur = PredicteurM1(chemin_json)
    attendu = m1["modele"].predict_proba(X)[:, 1]
    obtenu = np.array([predicteur.proba(x) for x in X.values.tolist()])
    ecart = np.abs(attendu - obtenu).max()
    print(f"Probabilités : {len(X)} lignes, écart maximal {ecart:.2e}")

    # SHAP : comparaison avec les contributions calculées par xgboost (pred_contribs)
    alertes = X[attendu >= m1["seuil"]].head(200)
    contrib = m1["modele"].get_booster().predict(xgb.DMatrix(alertes), pred_contribs=True)[:, :-1]
    obtenu = np.array([predicteur.contributions(x) for x in alertes.values.tolist()])
    ecart_shap = np.abs(contrib - obtenu).max()
    print(f"SHAP : {len(alertes)} alertes, écart maximal {ecart_shap:.2e}")
    print("Exemple :", predicteur.top_causes(alertes.values.tolist()[0]))

    if ecart > 1e-5 or ecart_shap > 1e-3:
        raise SystemExit("Le prédicteur en Python pur ne donne pas les mêmes résultats que xgboost")
    print("Vérification réussie : même résultat que xgboost")


def lire_arguments():
    parser = argparse.ArgumentParser(description="Export de M1 en JSON")
    parser.add_argument("--modele", default="~/data/backblaze/modeles/m1_xgboost.joblib")
    parser.add_argument("--sortie", default=os.path.join(os.path.dirname(__file__), "modele_m1.json"))
    parser.add_argument("--verifier", metavar="PARQUET", help="données nettoyées pour la vérification")
    parser.add_argument("--disques", type=int, default=300,
                        help="disques sains utilisés pour la vérification")
    return parser.parse_args()


def main():
    args = lire_arguments()
    m1 = joblib.load(os.path.expanduser(args.modele))
    exporter(m1, args.sortie)
    if args.verifier:
        verifier(m1, args.sortie, args.verifier, args.disques)


if __name__ == "__main__":
    main()
