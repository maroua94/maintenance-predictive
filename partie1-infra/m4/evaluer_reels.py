"""
Évaluation de M4 sur les logs réels de GNS3 (SCRUM-43, test 1).

Le modèle entraîné sur les logs simulés (modele_m4.joblib) classe chaque log
réel. On compare sa réponse à la famille attendue (logs_reels_etiquetes.csv),
puis on liste les messages mal classés pour comprendre ses erreurs.

Exemple :
    python evaluer_reels.py --modele modele_m4.joblib --logs logs_reels_etiquetes.csv
"""

import argparse

import joblib
import pandas as pd

from entrainer_m4 import SCENARIOS, classer
from pretraitement import nettoyer


def lire_arguments():
    parser = argparse.ArgumentParser(description="Évaluation de M4 sur les logs réels")
    parser.add_argument("--modele", default="modele_m4.joblib")
    parser.add_argument("--logs", default="logs_reels_etiquetes.csv")
    parser.add_argument("--sortie", default="evaluation_reels.csv")
    return parser.parse_args()


def main():
    args = lire_arguments()
    pd.set_option("display.width", 200)
    pd.set_option("display.max_columns", None)
    pd.set_option("display.max_colwidth", 90)

    modele_m4 = joblib.load(args.modele)
    logs = pd.read_csv(args.logs)

    logs["famille_m4"] = [classer(modele_m4, m) for m in logs["message"]]
    logs["prediction"] = logs["famille_m4"].map(SCENARIOS).fillna("autre")
    logs["juste"] = logs["prediction"] == logs["scenario"]
    logs.to_csv(args.sortie, index=False)

    justes = logs["juste"].sum()
    print(f"Logs réels bien classés : {justes}/{len(logs)} ({justes / len(logs):.1%})\n")

    print("Score par famille attendue :")
    print(logs.groupby("scenario")["juste"].agg(["sum", "count"])
          .rename(columns={"sum": "justes", "count": "logs"}), "\n")

    print("Famille prédite / famille attendue :")
    print(pd.crosstab(logs["prediction"], logs["scenario"]), "\n")

    erreurs = logs[~logs["juste"]].copy()
    erreurs["texte"] = erreurs["message"].map(nettoyer)
    resume = (erreurs.groupby(["scenario", "prediction", "texte"]).size()
              .reset_index(name="nb").sort_values("nb", ascending=False))
    print("Messages mal classés (texte nettoyé) :")
    print(resume.to_string(index=False))
    print(f"\nDétail enregistré dans {args.sortie}")


if __name__ == "__main__":
    main()
