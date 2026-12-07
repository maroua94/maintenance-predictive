"""
Écriture dans InfluxDB 2 par son API HTTP (bibliothèque standard Python uniquement).

Utilisable par toutes les parties pour envoyer leurs résultats au dashboard
(voir docs/format_influxdb.md) :

    from influx import ajouter_options_influx, envoyer, ligne
    lignes = [ligne("anomalies_reseau", {"device_id": "R1"}, {"score": 0.93, "anomalie": 1}, horodatage)]
    envoyer(lignes, args)       # args issu d'un parser où ajouter_options_influx() a été appelé
"""

import math
import os
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, time, timezone


def _echapper(texte) -> str:
    return (str(texte).replace("\\", "\\\\").replace(",", "\\,")
            .replace("=", "\\=").replace(" ", "\\ "))


def _valeur(v):
    """int -> 12i ; décimal -> 12.5 ; texte -> "..." ; None / NaN / texte vide -> None (champ ignoré)."""
    if v is None:
        return None
    if isinstance(v, str):
        if not v:
            return None
        texte = " ".join(v.split()).replace("\\", "\\\\").replace('"', '\\"')
        return f'"{texte}"'
    if isinstance(v, bool):
        return f"{int(v)}i"
    if isinstance(v, int):
        return f"{v}i"
    v = float(v)
    return repr(v) if math.isfinite(v) else None


def ligne(measurement: str, tags: dict, champs: dict, horodatage: datetime):
    """Une ligne au format line protocol, ou None si aucun champ n'a de valeur."""
    valeurs = [(k, _valeur(v)) for k, v in champs.items()]
    valeurs = [f"{_echapper(k)}={v}" for k, v in valeurs if v is not None]
    if not valeurs:
        return None
    etiquettes = "".join(f",{_echapper(k)}={_echapper(v)}"
                         for k, v in sorted(tags.items()) if v not in (None, ""))
    return f"{_echapper(measurement)}{etiquettes} {','.join(valeurs)} {int(horodatage.timestamp())}"


def minuit(d) -> datetime:
    """date -> datetime à 00:00 UTC."""
    return datetime.combine(d, time.min, tzinfo=timezone.utc)


def maintenant() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)


def ecrire_influx(lignes: list, url: str, token: str, org: str, bucket: str) -> None:
    requete = urllib.parse.urlencode({"org": org, "bucket": bucket, "precision": "s"})
    adresse = f"{url.rstrip('/')}/api/v2/write?{requete}"
    for i in range(0, len(lignes), 5000):
        lot = "\n".join(lignes[i:i + 5000]).encode("utf-8")
        req = urllib.request.Request(adresse, data=lot, method="POST", headers={
            "Authorization": f"Token {token}",
            "Content-Type": "text/plain; charset=utf-8",
        })
        try:
            with urllib.request.urlopen(req, timeout=30):
                pass
        except urllib.error.HTTPError as e:
            raise SystemExit(f"InfluxDB a refusé l'écriture ({e.code}) : {e.read().decode(errors='replace')}")
    print(f"{len(lignes)} points écrits dans InfluxDB ({url}, bucket {bucket})")


def ajouter_options_influx(parser) -> None:
    parser.add_argument("--influx-url", default=os.getenv("INFLUXDB_URL", "http://influxdb:8086"))
    parser.add_argument("--influx-token", default=os.getenv("INFLUXDB_TOKEN"))
    parser.add_argument("--influx-org", default=os.getenv("INFLUXDB_ORG", "ensa"))
    parser.add_argument("--influx-bucket", default=os.getenv("INFLUXDB_BUCKET", "maintenance"))
    parser.add_argument("--no-influx", action="store_true", help="calculer sans écrire dans InfluxDB")
    parser.add_argument("--line-protocol", help="fichier local où écrire aussi les points (contrôle)")


def envoyer(lignes: list, args) -> None:
    lignes = [x for x in lignes if x is not None]
    if args.line_protocol:
        with open(args.line_protocol, "w", encoding="utf-8") as f:
            f.write("\n".join(lignes) + "\n")
        print(f"{len(lignes)} points -> {args.line_protocol}")
    if args.no_influx:
        return
    if not args.influx_token:
        raise SystemExit("Token InfluxDB manquant : --influx-token ou variable INFLUXDB_TOKEN")
    ecrire_influx(lignes, args.influx_url, args.influx_token, args.influx_org, args.influx_bucket)
