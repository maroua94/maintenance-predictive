"""
Test 2 de M4 : entraînement avec une partie des logs réels (SCRUM-43).

Entraînement : logs simulés + logs réels de l'essai 1 (texte seulement).
Test         : logs réels de l'essai 2, jamais vus par le modèle.
Les logs hors essai (préparation, hors scénario) ne sont pas utilisés.

Choix de k : on garde le k qui classe le mieux les logs réels de l'essai 1
(données d'entraînement). L'essai 2 n'est utilisé qu'une fois, pour le test.
Les étiquettes ne servent qu'à ce choix et à la mesure : les groupes sont
toujours formés sans elles (non supervisé).

Exemple :
    python test2_reels.py --k-min 8 --k-max 16
"""

import argparse

import joblib
import pandas as pd
from sklearn.cluster import KMeans
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics import silhouette_score

from entrainer_m4 import GRAINE, SCENARIOS, mots_principaux, nommer
from pretraitement import nettoyer


def score(logs, noms, groupes):
    prediction = pd.Series(groupes, index=logs.index).map(noms).map(SCENARIOS).fillna("autre")
    return prediction, (prediction == logs["scenario"])


def entrainer(textes, k):
    vectoriseur = TfidfVectorizer()
    X = vectoriseur.fit_transform(textes)
    kmeans = KMeans(n_clusters=k, n_init=10, random_state=GRAINE).fit(X)
    noms = {g: nommer(m) for g, m in enumerate(mots_principaux(vectoriseur, kmeans))}
    return vectoriseur, kmeans, noms, X


def choisir_k(entrainement, reels_essai1, k_min, k_max):
    """k qui classe le mieux les logs réels de l'essai 1 (à égalité, le plus petit)."""
    print("Choix de k (logs réels de l'essai 1) :")
    meilleur, meilleur_score = k_min, -1.0
    for k in range(k_min, k_max + 1):
        vectoriseur, kmeans, noms, _ = entrainer(entrainement["texte"], k)
        groupes = kmeans.predict(vectoriseur.transform(reels_essai1["texte"]))
        _, justes = score(reels_essai1, noms, groupes)
        print(f"  k = {k:<2} bien classés {justes.mean():.1%}")
        if justes.mean() > meilleur_score:
            meilleur, meilleur_score = k, justes.mean()
    print(f"-> k = {meilleur}\n")
    return meilleur


def lire_arguments():
    parser = argparse.ArgumentParser(description="Test 2 de M4 sur les logs réels")
    parser.add_argument("--simules", default="logs_m4.csv")
    parser.add_argument("--reels", default="logs_reels_etiquetes.csv")
    parser.add_argument("--k-min", type=int, default=8)
    parser.add_argument("--k-max", type=int, default=16)
    parser.add_argument("--sortie", default="modele_m4.joblib")
    return parser.parse_args()


def main():
    args = lire_arguments()
    pd.set_option("display.width", 200)
    pd.set_option("display.max_columns", None)

    simules = pd.read_csv(args.simules)
    reels = pd.read_csv(args.reels)
    entrainement = pd.concat([simules, reels[reels["essai"] == 1]], ignore_index=True)
    test = reels[reels["essai"] == 2].reset_index(drop=True)
    entrainement["texte"] = entrainement["message"].map(nettoyer)
    test["texte"] = test["message"].map(nettoyer)
    print(f"Entraînement : {len(simules)} simulés + {len(entrainement) - len(simules)} réels (essai 1)")
    print(f"Test         : {len(test)} réels (essai 2)\n")

    essai1 = entrainement.iloc[len(simules):]
    k = choisir_k(entrainement, essai1, args.k_min, args.k_max)
    vectoriseur, kmeans, noms, X = entrainer(entrainement["texte"], k)
    mots = mots_principaux(vectoriseur, kmeans)

    for g in range(k):
        print(f"Groupe {g:<2} -> {noms[g]:<26} mots : {', '.join(mots[g][:5])}")

    _, justes_ent = score(entrainement, noms, kmeans.labels_)
    silhouette = silhouette_score(X, kmeans.labels_, metric="cosine")
    print(f"\nEntraînement : silhouette {silhouette:.3f}, bien classés {justes_ent.mean():.1%}")

    groupes_test = kmeans.predict(vectoriseur.transform(test["texte"]))
    test["prediction"], test["juste"] = score(test, noms, groupes_test)
    print(f"Test (essai 2) : {test['juste'].sum()}/{len(test)} bien classés ({test['juste'].mean():.1%})\n")

    print("Score par famille (test) :")
    print(test.groupby("scenario")["juste"].agg(["sum", "count"])
          .rename(columns={"sum": "justes", "count": "logs"}), "\n")
    erreurs = test[~test["juste"]]
    if not erreurs.empty:
        print("Messages mal classés (test) :")
        print(erreurs.groupby(["scenario", "prediction", "texte"]).size()
              .reset_index(name="nb").to_string(index=False))

    joblib.dump({"vectoriseur": vectoriseur, "kmeans": kmeans, "noms": noms}, args.sortie)
    print(f"\nModèle sauvegardé dans {args.sortie}")


if __name__ == "__main__":
    main()
