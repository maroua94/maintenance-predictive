"""M3 pour les routeurs GNS3 : Isolation Forest sur les écarts à la normale récente et règle sur les interfaces."""

import argparse
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from comparer_modeles import GRAINE, alertes_persistantes
from donnees import charger_snmp

COLONNES_MODELE = ["ecart_cpu", "ecart_in", "ecart_out"]


def ecarts(df, fenetre, min_releves):
    """Écart de chaque relevé à la médiane des minutes précédentes du même routeur."""
    resultats = []
    for _, releves in df.sort_values("event_time").groupby("device_id"):
        releves = releves.set_index("event_time")
        # closed="left" : la médiane ne contient que des relevés passés
        mediane = releves[["cpu_pct", "in_mbps", "out_mbps"]].rolling(
            fenetre, closed="left", min_periods=min_releves).median()
        releves["ecart_cpu"] = releves["cpu_pct"] - mediane["cpu_pct"]
        releves["ecart_in"] = releves["in_mbps"] / mediane["in_mbps"] - 1
        releves["ecart_out"] = releves["out_mbps"] / mediane["out_mbps"] - 1
        resultats.append(releves.reset_index())
    resultat = pd.concat(resultats, ignore_index=True)
    resultat[COLONNES_MODELE] = resultat[COLONNES_MODELE].replace([np.inf, -np.inf], np.nan)
    return resultat


def regle(df):
    """Panne franche : une interface down ou de nouvelles erreurs."""
    return (df["if_down"].fillna(0) > 0) | (df["if_errors"].fillna(0) > 0)


def entrainer(normaux, quantile, persistance, fenetre, min_releves):
    X = normaux[COLONNES_MODELE].dropna()
    pipeline = make_pipeline(StandardScaler(), IsolationForest(n_estimators=200, random_state=GRAINE))
    pipeline.fit(X)
    seuil = float(np.quantile(-pipeline.score_samples(X), quantile))
    return {"pipeline": pipeline, "seuil": seuil, "colonnes": COLONNES_MODELE, "quantile": quantile,
            "persistance": persistance, "fenetre": fenetre, "min_releves": min_releves}


def detecter(releves, modele):
    """Ajoute les écarts, le score, les deux alertes et l'anomalie finale à chaque relevé."""
    df = ecarts(releves, modele["fenetre"], modele["min_releves"])
    complets = df[modele["colonnes"]].notna().all(axis=1)
    df["score"] = np.nan
    df.loc[complets, "score"] = -modele["pipeline"].score_samples(df.loc[complets, modele["colonnes"]])
    suspect = (df["score"] > modele["seuil"]).astype(int)
    df["alerte_modele"] = alertes_persistantes(df, suspect, modele["persistance"])
    df["alerte_regle"] = regle(df)
    df["anomalie"] = (df["alerte_modele"] | df["alerte_regle"]).astype(int)
    return df


def episodes(df):
    """Regroupe les relevés en anomalie qui se suivent, routeur par routeur."""
    numero = (df["anomalie"] != df.groupby("device_id")["anomalie"].shift()).cumsum()
    alertes = df[df["anomalie"] == 1].groupby(["device_id", numero[df["anomalie"] == 1]]).agg(
        debut=("event_time", "min"), fin=("event_time", "max"), releves=("anomalie", "size"),
        par_regle=("alerte_regle", "sum"), par_modele=("alerte_modele", "sum"))
    return alertes.reset_index(level=1, drop=True).reset_index()


def entre(df, date, debut, fin):
    return df[df["event_time"].between(pd.Timestamp(f"{date} {debut}", tz="UTC"),
                                       pd.Timestamp(f"{date} {fin}", tz="UTC"))].reset_index(drop=True)


def lire_arguments():
    dossier = Path.home() / "donnees-m3"
    parser = argparse.ArgumentParser(description="Entraînement de M3 sur les relevés SNMP normaux des routeurs")
    parser.add_argument("--clean", default=str(dossier / "clean"), help="copie locale de /data/network/clean")
    parser.add_argument("--date", default="2026-12-05", help="journée des relevés")
    parser.add_argument("--debut", default="20:50:00", help="début de la période normale (UTC)")
    parser.add_argument("--fin", default="22:09:27", help="fin de la période normale (UTC)")
    parser.add_argument("--quantile", type=float, default=0.99, help="seuil sur les scores d'entraînement")
    parser.add_argument("--persistance", type=int, default=5, help="relevés suspects consécutifs avant une alerte")
    parser.add_argument("--fenetre", default="5min", help="durée de la normale récente")
    parser.add_argument("--min-releves", type=int, default=6, help="relevés passés nécessaires pour un écart")
    parser.add_argument("--sortie", default=str(dossier / "m3_routeurs.joblib"), help="fichier du modèle")
    return parser.parse_args()


def main():
    args = lire_arguments()
    releves = charger_snmp(args.clean, args.date)
    # Les écarts sont calculés sur toute la journée pour que chaque relevé ait son passé
    normaux = entre(ecarts(releves, args.fenetre, args.min_releves), args.date, args.debut, args.fin)

    modele = entrainer(normaux, args.quantile, args.persistance, args.fenetre, args.min_releves)
    joblib.dump(modele, args.sortie)

    resultat = entre(detecter(releves, modele), args.date, args.debut, args.fin)
    print(f"relevés normaux : {len(normaux)} ({normaux['device_id'].nunique()} routeurs)")
    print(f"colonnes du modèle : {', '.join(modele['colonnes'])} (normale récente : {args.fenetre})")
    print(f"seuil du score : {modele['seuil']:.4f} (quantile {args.quantile}, persistance {args.persistance})")
    print("\nalertes sur la période normale (fausses alertes) :")
    print(resultat.groupby("device_id")[["alerte_modele", "alerte_regle", "anomalie"]].sum().to_string())
    print(f"\nmodèle enregistré dans {args.sortie}")


if __name__ == "__main__":
    main()
