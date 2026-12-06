"""Export du M3 des routeurs en JSON, pour l'utiliser sans scikit-learn dans le job Spark Streaming."""

import argparse
import json
from pathlib import Path

import joblib
import pandas as pd


def exporter(modele):
    scaler, foret = modele["pipeline"][0], modele["pipeline"][1]
    arbres = []
    for numero, arbre in enumerate(foret.estimators_):
        t = arbre.tree_
        feuilles = t.children_left == -1
        # Longueur de chemin d'une feuille : profondeur + correction pour les points restés dans la feuille
        longueur = foret._decision_path_lengths[numero] + foret._average_path_length_per_tree[numero] - 1.0
        arbres.append({
            "gauche": t.children_left.tolist(),
            "droite": t.children_right.tolist(),
            "colonne": [-1 if feuille else int(foret.estimators_features_[numero][f])
                        for f, feuille in zip(t.feature, feuilles)],
            "seuil": t.threshold.tolist(),
            "longueur": [float(v) if feuille else 0.0 for v, feuille in zip(longueur, feuilles)],
        })
    return {
        "colonnes": modele["colonnes"],
        "moyenne": scaler.mean_.tolist(),
        "ecart_type": scaler.scale_.tolist(),
        "max_samples": int(foret._max_samples),
        "arbres": arbres,
        "seuil": modele["seuil"],
        "persistance": modele["persistance"],
        "fenetre_secondes": int(pd.Timedelta(modele["fenetre"]).total_seconds()),
        "min_releves": modele["min_releves"],
    }


def lire_arguments():
    dossier = Path.home() / "donnees-m3"
    parser = argparse.ArgumentParser(description="Export du M3 des routeurs en JSON")
    parser.add_argument("--modele", default=str(dossier / "m3_routeurs.joblib"), help="modèle entraîné")
    parser.add_argument("--sortie", default=str(Path(__file__).parent / "modele_m3.json"),
                        help="fichier JSON, à côté de detecteur_m3.py pour le job streaming")
    return parser.parse_args()


def main():
    args = lire_arguments()
    export = exporter(joblib.load(args.modele))
    with open(args.sortie, "w", encoding="utf-8") as f:
        json.dump(export, f)
    print(f"{len(export['arbres'])} arbres exportés dans {args.sortie}")


if __name__ == "__main__":
    main()
