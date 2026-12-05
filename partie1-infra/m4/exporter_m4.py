"""
Export du modèle M4 en JSON pour le streaming (SCRUM-59).

Lit modele_m4.joblib (TF-IDF + K-Means), écrit le vocabulaire, les poids idf,
les centres et les noms des groupes dans modele_m4.json, puis vérifie que
classeur_m4.py donne exactement les mêmes groupes que scikit-learn.

Exemple :
    python exporter_m4.py --verifier logs_reels_etiquetes.csv
"""

import argparse
import json

import joblib
import pandas as pd

from classeur_m4 import ClasseurM4
from pretraitement import nettoyer


def exporter(modele, chemin):
    vectoriseur, kmeans = modele["vectoriseur"], modele["kmeans"]
    reglages = vectoriseur.get_params()
    attendus = {"norm": "l2", "use_idf": True, "smooth_idf": True, "sublinear_tf": False,
                "lowercase": True, "ngram_range": (1, 1), "analyzer": "word"}
    for cle, valeur in attendus.items():
        if reglages[cle] != valeur:
            raise SystemExit(f"Réglage TF-IDF non pris en charge : {cle} = {reglages[cle]}")

    contenu = {
        "vocabulaire": {mot: int(i) for mot, i in vectoriseur.vocabulary_.items()},
        "idf": [float(x) for x in vectoriseur.idf_],
        "centres": kmeans.cluster_centers_.tolist(),
        "noms": {str(g): nom for g, nom in modele["noms"].items()},
    }
    with open(chemin, "w", encoding="utf-8") as fichier:
        json.dump(contenu, fichier, ensure_ascii=False)
    print(f"Modèle exporté dans {chemin} : {len(contenu['vocabulaire'])} mots, "
          f"{len(contenu['centres'])} groupes")


def verifier(modele, chemin_json, chemin_logs):
    messages = pd.read_csv(chemin_logs)["message"]
    attendu = modele["kmeans"].predict(modele["vectoriseur"].transform(messages.map(nettoyer)))
    classeur = ClasseurM4(chemin_json)
    obtenu = [classeur.groupe(m) for m in messages]
    identiques = sum(int(a) == b for a, b in zip(attendu, obtenu))
    print(f"Vérification sur {chemin_logs} : {identiques}/{len(messages)} groupes identiques")
    if identiques != len(messages):
        raise SystemExit("Le classeur JSON ne donne pas les mêmes résultats que scikit-learn")


def lire_arguments():
    parser = argparse.ArgumentParser(description="Export de M4 en JSON pour le streaming")
    parser.add_argument("--modele", default="modele_m4.joblib")
    parser.add_argument("--sortie", default="modele_m4.json")
    parser.add_argument("--verifier", nargs="*", default=[], help="fichiers CSV de logs à comparer")
    return parser.parse_args()


def main():
    args = lire_arguments()
    modele = joblib.load(args.modele)
    exporter(modele, args.sortie)
    for chemin in args.verifier:
        verifier(modele, args.sortie, chemin)


if __name__ == "__main__":
    main()
