"""
Étiquetage des logs réels de GNS3 pour évaluer M4 (SCRUM-43).

Associe chaque log reçu le 1er décembre à l'essai de Marwa qui l'a provoqué
(partie3-reseau/gns3/scenarios_m4.csv), puis lui donne la famille d'incident
attendue d'après son type de message Cisco. Ces étiquettes servent uniquement
à évaluer M4, jamais à l'entraîner.

Règles (scenarios_m4.md) :
- fenêtre d'un essai : de `debut` à `fin` + 60 secondes, sur `event_time` ;
- coupure de câble : les deux routeurs du lien sont concernés ;
- avant T0 : préparation, pas un scénario.

Exemple :
    python etiqueter_reels.py --logs donnees_reelles --scenarios scenarios_m4.csv
"""

import argparse
import re

import pandas as pd

MARGE = pd.Timedelta(seconds=60)

# Famille attendue selon l'en-tête Cisco (FACILITÉ-MNÉMONIQUE), mêmes codes que le générateur
FAMILLE_PAR_ENTETE = {
    "OSPF-ADJCHG": "ospf",
    "LINEPROTO-UPDOWN": "interface",
    "LINK-UPDOWN": "interface",
    "LINK-CHANGED": "interface",
    "SYS-CONFIG_I": "configuration",
    "SYS-RELOAD": "redemarrage",
    "SYS-RESTART": "redemarrage",
    "SNMP-COLDSTART": "redemarrage",
    "SYS-LOGGINGHOST_STARTSTOP": "redemarrage",
    "SEC_LOGIN-LOGIN_FAILED": "securite",
    "SEC_LOGIN-LOGIN_SUCCESS": "securite",
    "SYS-LOGOUT": "securite",
    "SYS-CPUHOG": "ressources",
    "SYS-MALLOCFAIL": "ressources",
}
ENTETE = re.compile(r"%(\w+)-\d-(\w+):")


def lire_fenetres(chemin):
    """Une ligne par essai : routeur, scénario, essai, début et fin de fenêtre."""
    reperes = pd.read_csv(chemin, parse_dates=["heure_utc"])
    t0 = reperes.loc[reperes["repere"] == "T0", "heure_utc"].iloc[0]

    essais = reperes[reperes["repere"].isin(["debut", "fin"])]
    fenetres = essais.pivot_table(index=["routeur", "scenario", "element", "essai"],
                                  columns="repere", values="heure_utc", aggfunc="first").reset_index()
    fenetres["fin"] = fenetres["fin"] + MARGE

    # Coupure de câble : la fenêtre vaut pour les deux extrémités du lien
    lignes = []
    for _, f in fenetres.iterrows():
        routeurs = f["element"].split("-") if f["scenario"] == "coupure_cable" else [f["routeur"]]
        for r in routeurs:
            lignes.append({"routeur": r, "situation": f["scenario"], "essai": int(f["essai"]),
                           "debut": f["debut"], "fin": f["fin"]})
    return pd.DataFrame(lignes), t0


def situation(log, fenetres, t0):
    if log["event_time"] < t0:
        return "preparation", 0
    candidats = fenetres[(fenetres["routeur"] == log["device_id"])
                         & (fenetres["debut"] <= log["event_time"])
                         & (log["event_time"] <= fenetres["fin"])]
    if candidats.empty:
        return "hors_scenario", 0
    f = candidats.iloc[0]
    return f["situation"], f["essai"]


def famille_attendue(message, situation_log):
    entete = ENTETE.search(message)
    if entete:
        texte = message.lower()
        if entete.group(2) == "CONFIG_I" and "from memory" in texte:
            return "redemarrage"           # configuration chargée au démarrage
        return FAMILLE_PAR_ENTETE.get(f"{entete.group(1)}-{entete.group(2)}", "autre")
    # Ligne sans en-tête Cisco (version, copyright...) : affichée au redémarrage
    return "redemarrage" if situation_log == "reload" else "autre"


def lire_arguments():
    parser = argparse.ArgumentParser(description="Étiquetage des logs réels GNS3")
    parser.add_argument("--logs", default="donnees_reelles", help="dossier Parquet exporté de HDFS")
    parser.add_argument("--scenarios", default="scenarios_m4.csv")
    parser.add_argument("--sortie", default="logs_reels_etiquetes.csv")
    return parser.parse_args()


def main():
    args = lire_arguments()
    pd.set_option("display.width", 200)

    logs = pd.read_parquet(args.logs, columns=["device_id", "event_time", "message", "severity"])
    logs["event_time"] = pd.to_datetime(logs["event_time"], utc=True)
    logs = logs.sort_values("event_time").reset_index(drop=True)
    fenetres, t0 = lire_fenetres(args.scenarios)

    logs[["situation", "essai"]] = logs.apply(lambda log: situation(log, fenetres, t0),
                                              axis=1, result_type="expand")
    logs["scenario"] = [famille_attendue(m, s) for m, s in zip(logs["message"], logs["situation"])]
    logs["timestamp"] = logs["event_time"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    colonnes = ["timestamp", "device_id", "severity", "message", "scenario", "situation", "essai"]
    logs[colonnes].to_csv(args.sortie, index=False)

    print(f"{len(logs)} logs étiquetés dans {args.sortie}\n")
    print("Situation (scénario de Marwa) / famille attendue :")
    print(pd.crosstab(logs["situation"], logs["scenario"], margins=True, margins_name="total"))


if __name__ == "__main__":
    main()
