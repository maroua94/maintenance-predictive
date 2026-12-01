"""Évaluation d'Isolation Forest sur plusieurs jeux de test et réglage de l'alerte (M3)."""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from comparer_modeles import GRAINE, alertes_persistantes
from donnees import charger_jsonl, charger_parquet, decouper, separer


def entrainer(entrainement, taille_echantillon):
    X_train, _ = separer(entrainement)
    echantillon = X_train.sample(taille_echantillon, random_state=GRAINE)
    pipeline = make_pipeline(StandardScaler(), IsolationForest(n_estimators=200, random_state=GRAINE))
    pipeline.fit(echantillon)
    return pipeline, -pipeline.score_samples(echantillon)


def compter(df, persistante):
    """Une ligne par équipement : en panne ou non, détecté ou non, délai et fausse alerte."""
    lignes = []
    for device, releves in df.assign(persistante=persistante).groupby("device_id"):
        en_panne = releves["scenario"] != "normal"
        ligne = {"device_id": device, "en_panne": en_panne.any(), "delai": np.nan, "alerte": False}
        if en_panne.any():
            ligne["scenario"] = releves.loc[en_panne, "scenario"].iloc[0]
            alertes = releves.loc[en_panne & releves["persistante"], "event_time"]
            if not alertes.empty:
                ligne["alerte"] = True
                debut = releves.loc[en_panne, "event_time"].min()
                ligne["delai"] = (alertes.min() - debut).total_seconds() / 60
        else:
            ligne["alerte"] = bool(releves["persistante"].any())
        lignes.append(ligne)
    return pd.DataFrame(lignes)


def resumer(equipements):
    pannes = equipements[equipements["en_panne"]]
    normaux = equipements[~equipements["en_panne"]]
    return {
        "pannes détectées": f"{int(pannes['alerte'].sum())}/{len(pannes)}",
        "taux de détection (%)": round(100 * pannes["alerte"].mean(), 1),
        "délai médian (min)": round(pannes["delai"].median(), 1),
        "fausses alertes": f"{int(normaux['alerte'].sum())}/{len(normaux)}",
        "taux de fausses alertes (%)": round(100 * normaux["alerte"].mean(), 1),
    }


def evaluer(jeux, scores, seuil, nb_releves):
    """Résultats par équipement pour un réglage, tous jeux confondus."""
    resultats = []
    for nom, df in jeux.items():
        alerte = (scores[nom] > seuil).astype(int)
        equipements = compter(df, alertes_persistantes(df, alerte, nb_releves))
        resultats.append(equipements.assign(jeu=nom))
    return pd.concat(resultats, ignore_index=True)


def lire_arguments():
    dossier = Path.home() / "donnees-m3"
    parser = argparse.ArgumentParser(description="Évaluation et réglage de M3 sur plusieurs jeux de test")
    parser.add_argument("--clean", default=str(dossier / "clean"), help="copie locale de /data/network/clean")
    parser.add_argument("--date", default="2026-11-26", help="journée à utiliser")
    parser.add_argument("--tests", nargs="*", default=sorted(str(f) for f in dossier.glob("test_graine*.jsonl")),
                        help="fichiers de test supplémentaires")
    parser.add_argument("--echantillon", type=int, default=20000, help="lignes utilisées pour l'entraînement")
    parser.add_argument("--quantiles", type=float, nargs="+", default=[0.95, 0.97, 0.99], help="seuils à essayer")
    parser.add_argument("--persistances", type=int, nargs="+", default=[1, 3, 5], help="persistances à essayer")
    parser.add_argument("--quantile", type=float, default=0.95, help="seuil du réglage détaillé")
    parser.add_argument("--persistance", type=int, default=5, help="persistance du réglage détaillé")
    parser.add_argument("--sortie", default=str(dossier / "reglage_m3.csv"), help="tableau des réglages")
    return parser.parse_args()


def main():
    args = lire_arguments()
    entrainement, test = decouper(charger_parquet(args.clean, args.date))
    jeux = {"test 80/20": test}
    for fichier in args.tests:
        jeux[Path(fichier).stem] = charger_jsonl(fichier)

    pipeline, scores_train = entrainer(entrainement, args.echantillon)
    scores = {nom: -pipeline.score_samples(separer(df)[0]) for nom, df in jeux.items()}

    reglages = []
    for quantile in args.quantiles:
        seuil = np.quantile(scores_train, quantile)
        for nb_releves in args.persistances:
            ligne = {"quantile": quantile, "persistance": nb_releves}
            ligne.update(resumer(evaluer(jeux, scores, seuil, nb_releves)))
            reglages.append(ligne)
    tableau = pd.DataFrame(reglages)
    print(f"---- Réglages sur {len(jeux)} jeux de test ----")
    print(tableau.to_string(index=False))
    tableau.to_csv(args.sortie, index=False)

    detail = evaluer(jeux, scores, np.quantile(scores_train, args.quantile), args.persistance)
    print(f"\n---- Détail pour quantile {args.quantile} et persistance {args.persistance} ----")
    par_jeu = pd.DataFrame([{"jeu": nom, **resumer(groupe)} for nom, groupe in detail.groupby("jeu", sort=False)])
    print(par_jeu.to_string(index=False))
    pannes = detail[detail["en_panne"]]
    print("\ndélai médian par type de panne (min) :")
    print(pannes.groupby("scenario")["delai"].median().round(1).to_string())
    print(f"\nrésultats enregistrés dans {args.sortie}")


if __name__ == "__main__":
    main()
