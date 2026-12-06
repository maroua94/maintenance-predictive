"""Application de M3 aux relevés d'un test de pannes sur les routeurs GNS3."""

import argparse
from pathlib import Path

import joblib

from donnees import charger_snmp
from m3_routeurs import detecter, entre, episodes


def lire_arguments():
    dossier = Path.home() / "donnees-m3"
    parser = argparse.ArgumentParser(description="Alertes de M3 pendant un test de pannes")
    parser.add_argument("--clean", default=str(dossier / "clean"), help="copie locale de /data/network/clean")
    parser.add_argument("--modele", default=str(dossier / "m3_routeurs.joblib"), help="fichier du modèle")
    parser.add_argument("--date", default="2026-12-05", help="journée du test")
    parser.add_argument("--debut", default="23:10:55", help="début du test (UTC)")
    parser.add_argument("--fin", default="23:26:29", help="fin du test (UTC)")
    return parser.parse_args()


def main():
    args = lire_arguments()
    modele = joblib.load(args.modele)
    releves = charger_snmp(args.clean, args.date)
    resultat = entre(detecter(releves, modele), args.date, args.debut, args.fin)

    print(f"relevés du test : {len(resultat)}, de {args.debut} à {args.fin} UTC")
    print("\népisodes d'alerte :")
    print(episodes(resultat).to_string(index=False))


if __name__ == "__main__":
    main()
