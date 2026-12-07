"""
SCRUM-66 — Alertes e-mail expliquées, envoyées en moins d'une minute.

Toutes les 10 secondes, le service lit dans InfluxDB les dernières sorties des modèles
(docs/format_influxdb.md) et envoie un e-mail pour chaque nouvelle alerte :

  M1  predictions_panne   disque dont la probabilité de panne sous 7 jours dépasse le seuil (partie 2)
  M2  predictions_rul     disque dont la durée de vie restante prédite est sous le seuil (partie 4)
  M3  anomalies_reseau    routeur au comportement anormal (partie 3)
  M4  incidents_syslog    logs syslog d'une famille d'incidents critique (partie 1)

Chaque e-mail dit QUOI (équipement, prédiction), POURQUOI (champ `explication` écrit par le
modèle, ou à défaut une explication tirée des valeurs), QUE FAIRE, et QUAND : le délai entre
le calcul par le pipeline (`detecte_a`) et l'envoi de l'e-mail. Ce délai est aussi écrit dans
InfluxDB (measurement alertes_envoyees), pour le dashboard.

Anti-doublon : un même équipement n'est réalerté par le même modèle qu'après ALERTES_RELANCE_MIN.
Au tout premier démarrage, les alertes déjà présentes sont notées comme vues, sans e-mail.

Bibliothèque standard Python uniquement. Configuration par variables d'environnement
(voir docker-compose.yml de la partie 4 et .env.example).
"""

import csv
import html
import io
import json
import os
import smtplib
import ssl
import sys
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.message import EmailMessage
from email.utils import formatdate, make_msgid

sys.path.insert(0, os.getenv("CODE_INFLUX", "/opt/partie4"))
from influx import ecrire_influx, ligne  # noqa: E402  (partie4-restitution/spark/influx.py)

FAMILLES_CRITIQUES = "Interface / lien,Voisinage OSPF,Redémarrage,Ressources CPU / mémoire,Sécurité / connexion"
ACTIONS_M4 = {
    "Interface / lien": "Vérifier l'état et le câblage de l'interface (show interfaces, show ip interface brief).",
    "Voisinage OSPF": "Vérifier les adjacences OSPF et les liens entre routeurs (show ip ospf neighbor).",
    "Redémarrage": "Chercher la cause du redémarrage (show version, show logging) et surveiller le routeur.",
    "Ressources CPU / mémoire": "Identifier le processus en cause (show processes cpu sorted, show memory).",
    "Sécurité / connexion": "Vérifier les connexions et tentatives d'accès (show users, show logging).",
}
NOMS = {"M1": "M1 · panne de disque", "M2": "M2 · durée de vie restante",
        "M3": "M3 · anomalie réseau", "M4": "M4 · incidents syslog"}


# ---------------------------------------------------------------- configuration

@dataclass
class Config:
    influx_url: str = "http://influxdb:8086"
    influx_token: str = "maintenance-token-dev"
    influx_org: str = "ensa"
    influx_bucket: str = "maintenance"
    smtp_hote: str = "mailpit"
    smtp_port: int = 1025
    smtp_utilisateur: str = ""
    smtp_mot_de_passe: str = ""
    smtp_tls: str = "non"  # non | starttls | ssl
    expediteur: str = "Maintenance prédictive <alertes@maintenance-predictive.local>"
    destinataires: list = field(default_factory=lambda: ["equipe@maintenance-predictive.local"])
    relance_s: int = 6 * 3600
    intervalle_s: float = 10.0
    familles_m4: list = field(default_factory=lambda: FAMILLES_CRITIQUES.split(","))
    grafana_url: str = "http://localhost:3000"
    etat: str = "/etat/etat.json"
    au_demarrage: str = "ignorer"  # ignorer | envoyer
    max_par_mail: int = 20

    @classmethod
    def depuis_env(cls, env=os.environ):
        c = cls()
        texte = {"influx_url": "INFLUXDB_URL", "influx_token": "INFLUXDB_TOKEN", "influx_org": "INFLUXDB_ORG",
                 "influx_bucket": "INFLUXDB_BUCKET", "smtp_hote": "SMTP_HOTE",
                 "smtp_utilisateur": "SMTP_UTILISATEUR", "smtp_mot_de_passe": "SMTP_MOT_DE_PASSE",
                 "smtp_tls": "SMTP_TLS", "expediteur": "ALERTES_EXPEDITEUR", "grafana_url": "GRAFANA_URL",
                 "etat": "ALERTES_ETAT", "au_demarrage": "ALERTES_AU_DEMARRAGE"}
        for attr, var in texte.items():
            if env.get(var):
                setattr(c, attr, env[var])
        if env.get("SMTP_PORT"):
            c.smtp_port = int(env["SMTP_PORT"])
        if env.get("ALERTES_DESTINATAIRES"):
            c.destinataires = [x.strip() for x in env["ALERTES_DESTINATAIRES"].split(",") if x.strip()]
        if env.get("ALERTES_RELANCE_MIN"):
            c.relance_s = int(float(env["ALERTES_RELANCE_MIN"]) * 60)
        if env.get("ALERTES_INTERVALLE_S"):
            c.intervalle_s = float(env["ALERTES_INTERVALLE_S"])
        if env.get("ALERTES_FAMILLES_M4"):
            c.familles_m4 = [x.strip() for x in env["ALERTES_FAMILLES_M4"].split(",") if x.strip()]
        return c


# ---------------------------------------------------------------- lecture InfluxDB (Flux)

def lire_csv_flux(texte: str) -> list:
    """CSV renvoyé par /api/v2/query (sans annotations) -> liste de dictionnaires.
    Chaque tableau commence par sa propre ligne d'en-tête ; une ligne vide les sépare."""
    lignes, entete = [], None
    for rangee in csv.reader(io.StringIO(texte)):
        if not rangee or all(c == "" for c in rangee):
            entete = None
            continue
        if entete is None:
            entete = rangee
            continue
        d = {k: v for k, v in zip(entete, rangee) if k not in ("", "result", "table")}
        lignes.append(d)
    return lignes


def requete_flux(cfg: Config, flux: str) -> list:
    corps = json.dumps({"query": flux, "type": "flux",
                        "dialect": {"header": True, "annotations": [], "delimiter": ","}}).encode()
    req = urllib.request.Request(
        f"{cfg.influx_url.rstrip('/')}/api/v2/query?{urllib.parse.urlencode({'org': cfg.influx_org})}",
        data=corps, method="POST",
        headers={"Authorization": f"Token {cfg.influx_token}", "Content-Type": "application/json",
                 "Accept": "application/csv"})
    with urllib.request.urlopen(req, timeout=20) as r:
        return lire_csv_flux(r.read().decode("utf-8"))


def flux_dernieres_alertes(bucket, measurement, depuis, champ_alerte):
    return (f'from(bucket: "{bucket}")\n  |> range(start: {depuis})\n'
            f'  |> filter(fn: (r) => r._measurement == "{measurement}")\n  |> last()\n'
            '  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")\n'
            f'  |> filter(fn: (r) => r.{champ_alerte} == 1)\n  |> group()')


def flux_requetes(bucket: str) -> dict:
    return {
        "M1": flux_dernieres_alertes(bucket, "predictions_panne", 0, "alerte"),
        "M2": flux_dernieres_alertes(bucket, "predictions_rul", 0, "alerte"),
        "M3": flux_dernieres_alertes(bucket, "anomalies_reseau", "-15m", "anomalie"),
        "M4": (f'from(bucket: "{bucket}")\n  |> range(start: -5m)\n'
               '  |> filter(fn: (r) => r._measurement == "incidents_syslog")\n  |> last()\n'
               '  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")\n'
               '  |> filter(fn: (r) => r.nb_messages > 0)\n  |> group()'),
        "seuil": (f'from(bucket: "{bucket}")\n  |> range(start: 0)\n'
                  '  |> filter(fn: (r) => r._measurement == "seuil_choisi" and r._field == "seuil_jours")\n'
                  '  |> group()\n  |> sort(columns: ["_time"], desc: true)\n  |> limit(n: 1)'),
    }


# ---------------------------------------------------------------- alertes et explications

@dataclass
class Alerte:
    modele: str          # M1 à M4
    cle: str             # équipement (+ famille pour M4) : sert à l'anti-doublon
    point: str           # horodatage du point InfluxDB (_time)
    equipement: str
    titre: str
    pourquoi: str
    action: str
    details: dict
    reference: float = None   # instant du calcul (detecte_a) pour mesurer le délai


def _nombre(v, defaut=None):
    try:
        return float(v)
    except (TypeError, ValueError):
        return defaut


def _fr(x, decimales=1):
    return f"{x:.{decimales}f}".replace(".", ",")


def _instant(iso: str) -> float:
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


def _reference(r: dict, temps_reel: bool):
    """Instant de détection : detecte_a s'il est écrit ; sinon l'heure du point pour les flux temps réel."""
    detecte = _nombre(r.get("detecte_a"))
    if detecte:
        return detecte
    return _instant(r["_time"]) if temps_reel and r.get("_time") else None


def _jour(r):
    return r.get("_time", "")[:10]


def alertes_m1(lignes: list) -> list:
    out = []
    for r in lignes:
        proba = _nombre(r.get("proba_panne_7j"), 0.0)
        pourquoi = r.get("explication") or "probabilité calculée par M1 à partir des compteurs SMART du disque"
        out.append(Alerte(
            "M1", f"M1|{r['device_id']}", r["_time"], f"Disque {r['device_id']}",
            f"panne probable sous 7 jours ({_fr(100 * proba, 0)} %)", pourquoi,
            "Vérifier la sauvegarde des données et planifier le remplacement du disque.",
            {"Modèle de disque": r.get("model", "—"), "Probabilité de panne (7 j)": f"{_fr(100 * proba, 0)} %",
             "Relevé du": _jour(r)}, _reference(r, False)))
    return out


def alertes_m2(lignes: list, seuil=None) -> list:
    out = []
    for r in lignes:
        rul = _nombre(r.get("rul_predit"), 0.0)
        details = {"Modèle de disque": r.get("model", "—"), "Durée de vie restante prédite": f"{_fr(rul)} jours"}
        if seuil is not None:
            details["Seuil d'alerte"] = f"{int(seuil)} jours"
        details["Relevé du"] = _jour(r)
        out.append(Alerte(
            "M2", f"M2|{r['device_id']}", r["_time"], f"Disque {r['device_id']}",
            f"panne prévue dans {_fr(rul)} jours",
            r.get("explication") or "durée de vie restante prédite par M2 sous le seuil d'alerte",
            "Sauvegarder les données et remplacer le disque avant la date prévue.", details, _reference(r, False)))
    return out


def explication_m3(r: dict) -> str:
    if r.get("explication"):
        return r["explication"]
    if _nombre(r.get("alerte_regle"), 0) >= 1:
        return "panne franche : une interface est tombée ou de nouvelles erreurs d'interface sont apparues"
    ecarts = []
    cpu = _nombre(r.get("ecart_cpu"))
    if cpu is not None:
        ecarts.append((abs(cpu) / 10, f"CPU à {'+' if cpu >= 0 else ''}{_fr(cpu, 0)} points de sa normale récente"))
    for cle, nom in (("ecart_in", "trafic entrant"), ("ecart_out", "trafic sortant")):
        v = _nombre(r.get(cle))
        if v is not None:
            ecarts.append((abs(v), f"{nom} à {'+' if v >= 0 else ''}{_fr(100 * v, 0)} % de sa normale récente"))
    if ecarts:
        return " ; ".join(t for _, t in sorted(ecarts, reverse=True)[:2])
    return "score d'anomalie M3 au-dessus du seuil appris sur le fonctionnement normal"


def alertes_m3(lignes: list) -> list:
    out = []
    for r in lignes:
        score = _nombre(r.get("score"))
        details = {"Source": r.get("source", "—")}
        if score is not None:
            details["Score d'anomalie"] = _fr(score, 2)
        details["Mesure de"] = r.get("_time", "")[11:19] + " UTC"
        out.append(Alerte(
            "M3", f"M3|{r['device_id']}", r["_time"], f"Routeur {r['device_id']}", "comportement anormal",
            explication_m3(r),
            "Vérifier l'état des interfaces et la charge du routeur (show interfaces, show processes cpu).",
            details, _reference(r, True)))
    return out


def alertes_m4(lignes: list, familles: list) -> list:
    out = []
    for r in lignes:
        famille = r.get("famille", "")
        if famille not in familles:
            continue
        n = int(_nombre(r.get("nb_messages"), 0))
        out.append(Alerte(
            "M4", f"M4|{r['device_id']}|{famille}", r["_time"], f"Routeur {r['device_id']}",
            f"incidents « {famille} »",
            f"{n} message{'s' if n > 1 else ''} syslog classé{'s' if n > 1 else ''} par M4 dans la famille "
            f"« {famille} » pendant la minute de {r.get('_time', '')[11:16]} UTC",
            ACTIONS_M4.get(famille, "Consulter les logs du routeur."),
            {"Famille d'incidents": famille, "Messages (1 min)": str(n)}, _reference(r, True)))
    return out


# ---------------------------------------------------------------- anti-doublon

class Etat:
    def __init__(self, chemin: str):
        self.chemin = chemin
        self.vus = {}
        self.existait = False
        try:
            with open(chemin, encoding="utf-8") as f:
                self.vus = json.load(f)
            self.existait = True
        except (OSError, ValueError):
            pass

    def nouvelle(self, a: Alerte, maintenant: float, relance_s: int, envoyer: bool = True) -> bool:
        """True si l'alerte doit partir par e-mail (et la note comme envoyée)."""
        vu = self.vus.get(a.cle)
        if vu and vu["point"] == a.point:
            return False
        if vu and vu.get("envoi") is not None and maintenant - vu["envoi"] < relance_s:
            vu["point"] = a.point
            return False
        self.vus[a.cle] = {"point": a.point, "envoi": maintenant if envoyer else None}
        return envoyer

    def sauver(self):
        dossier = os.path.dirname(self.chemin)
        if dossier:
            os.makedirs(dossier, exist_ok=True)
        provisoire = self.chemin + ".tmp"
        with open(provisoire, "w", encoding="utf-8") as f:
            json.dump(self.vus, f)
        os.replace(provisoire, self.chemin)


# ---------------------------------------------------------------- e-mail

def _heure(t: float) -> str:
    return datetime.fromtimestamp(t, timezone.utc).strftime("%H:%M:%S UTC")


def delai(a: Alerte, envoi: float):
    return None if a.reference is None else round(max(0.0, envoi - a.reference), 1)


def _texte_delai(a: Alerte, envoi: float) -> str:
    d = delai(a, envoi)
    if d is None:
        return f"e-mail envoyé à {_heure(envoi)}"
    return f"détecté par le pipeline à {_heure(a.reference)} · e-mail envoyé à {_heure(envoi)} ({_fr(d, 0)} s)"


def composer(alertes: list, cfg: Config, envoi: float) -> EmailMessage:
    modele = alertes[0].modele
    lien = f"{cfg.grafana_url.rstrip('/')}/d/maintenance-predictive"
    if len(alertes) == 1:
        sujet = f"[Alerte {modele}] {alertes[0].equipement} : {alertes[0].titre}"
    else:
        sujet = f"[Alerte {modele}] {len(alertes)} équipements : {NOMS[modele].split(' · ')[1]}"
    montrees, reste = alertes[:cfg.max_par_mail], len(alertes) - cfg.max_par_mail

    texte = [f"{NOMS[modele]} — {len(alertes)} nouvelle{'s' if len(alertes) > 1 else ''} alerte"
             f"{'s' if len(alertes) > 1 else ''}", ""]
    blocs = []
    for a in montrees:
        texte += [f"■ {a.equipement} : {a.titre}", f"  Pourquoi : {a.pourquoi}", f"  Que faire : {a.action}"]
        texte += [f"  {k} : {v}" for k, v in a.details.items()]
        texte += [f"  Quand : {_texte_delai(a, envoi)}", ""]
        lignes_details = "".join(
            f'<tr><td style="padding:2px 12px 2px 0;color:#555">{html.escape(k)}</td>'
            f'<td style="padding:2px 0">{html.escape(str(v))}</td></tr>' for k, v in a.details.items())
        blocs.append(
            f'<div style="border-left:4px solid #c62828;padding:8px 14px;margin:0 0 16px;background:#fafafa">'
            f'<h2 style="margin:0 0 6px;font-size:17px;color:#111">{html.escape(a.equipement)} : '
            f'{html.escape(a.titre)}</h2>'
            f'<p style="margin:0 0 6px"><strong>Pourquoi :</strong> {html.escape(a.pourquoi)}</p>'
            f'<p style="margin:0 0 8px"><strong>Que faire :</strong> {html.escape(a.action)}</p>'
            f'<table style="font-size:14px;border-collapse:collapse">{lignes_details}</table>'
            f'<p style="margin:8px 0 0;font-size:13px;color:#555">{html.escape(_texte_delai(a, envoi))}</p></div>')
    if reste > 0:
        texte.append(f"… et {reste} autre{'s' if reste > 1 else ''} (voir le dashboard).")
        blocs.append(f"<p>… et {reste} autre{'s' if reste > 1 else ''} : voir le dashboard.</p>")
    texte += [f"Dashboard : {lien}", "", "Message automatique du projet Maintenance prédictive (SCRUM-66)."]

    msg = EmailMessage()
    msg["Subject"] = sujet
    msg["From"] = cfg.expediteur
    msg["To"] = ", ".join(cfg.destinataires)
    msg["Date"] = formatdate(envoi, localtime=False)
    msg["Message-ID"] = make_msgid(domain="maintenance-predictive.local")
    msg.set_content("\n".join(texte))
    msg.add_alternative(
        '<html><body style="font-family:Arial,Helvetica,sans-serif;font-size:15px;color:#111;max-width:680px">'
        f'<h1 style="font-size:19px;margin:0 0 14px">{html.escape(NOMS[modele])}</h1>{"".join(blocs)}'
        f'<p><a href="{html.escape(lien)}">Ouvrir le dashboard Grafana</a></p>'
        '<p style="font-size:12px;color:#555">Message automatique du projet Maintenance prédictive (SCRUM-66).</p>'
        '</body></html>', subtype="html")
    return msg


def envoyer_mail(cfg: Config, msg: EmailMessage) -> None:
    if cfg.smtp_tls == "ssl":
        serveur = smtplib.SMTP_SSL(cfg.smtp_hote, cfg.smtp_port, timeout=20, context=ssl.create_default_context())
    else:
        serveur = smtplib.SMTP(cfg.smtp_hote, cfg.smtp_port, timeout=20)
    with serveur:
        if cfg.smtp_tls == "starttls":
            serveur.starttls(context=ssl.create_default_context())
        if cfg.smtp_utilisateur:
            serveur.login(cfg.smtp_utilisateur, cfg.smtp_mot_de_passe)
        serveur.send_message(msg)


# ---------------------------------------------------------------- boucle

def collecter(cfg: Config, requete=requete_flux) -> list:
    q = flux_requetes(cfg.influx_bucket)
    alertes = []
    for modele in ("M1", "M2", "M3", "M4"):
        try:
            lignes = requete(cfg, q[modele])
        except (urllib.error.URLError, OSError, ValueError) as e:
            print(f"{modele} : lecture InfluxDB impossible ({e})")
            continue
        if modele == "M1":
            alertes += alertes_m1(lignes)
        elif modele == "M2":
            try:
                seuil = _nombre((requete(cfg, q["seuil"]) or [{}])[0].get("_value"))
            except (urllib.error.URLError, OSError, ValueError):
                seuil = None
            alertes += alertes_m2(lignes, seuil)
        elif modele == "M3":
            alertes += alertes_m3(lignes)
        else:
            alertes += alertes_m4(lignes, cfg.familles_m4)
    return alertes


def cycle(cfg: Config, etat: Etat, requete=requete_flux, envoyer=envoyer_mail, horloge=time.time,
          amorcage: bool = False) -> list:
    """Un passage : lit les alertes, envoie les nouvelles par e-mail, renvoie celles envoyées."""
    alertes = collecter(cfg, requete)
    maintenant = horloge()
    nouvelles = [a for a in alertes if etat.nouvelle(a, maintenant, cfg.relance_s, envoyer=not amorcage)]
    if amorcage:
        print(f"Démarrage : {len(alertes)} alertes déjà présentes notées comme vues (pas d'e-mail)")
    envoyees = []
    for modele in ("M1", "M2", "M3", "M4"):
        lot = sorted([a for a in nouvelles if a.modele == modele], key=lambda a: a.titre)
        if not lot:
            continue
        envoi = horloge()
        try:
            envoyer(cfg, composer(lot, cfg, envoi))
        except (smtplib.SMTPException, OSError) as e:
            print(f"{modele} : envoi de l'e-mail impossible ({e}), nouvel essai au prochain passage")
            for a in lot:
                etat.vus.pop(a.cle, None)
            continue
        envoyees += lot
        delais = [d for d in (delai(a, envoi) for a in lot) if d is not None]
        print(f"{modele} : e-mail envoyé pour {len(lot)} alerte(s)"
              + (f", délai max {_fr(max(delais), 0)} s" if delais else ""))
        try:
            t = datetime.fromtimestamp(int(envoi), timezone.utc)
            ecrire_influx([ligne("alertes_envoyees", {"modele": a.modele, "equipement": a.equipement},
                                 {"delai_s": delai(a, envoi), "titre": a.titre, "explication": a.pourquoi,
                                  "nb": 1}, t) for a in lot],
                          cfg.influx_url, cfg.influx_token, cfg.influx_org, cfg.influx_bucket)
        except (SystemExit, urllib.error.URLError, OSError) as e:
            print(f"alertes_envoyees non écrites dans InfluxDB ({e})")
    etat.sauver()
    return envoyees


def main():
    cfg = Config.depuis_env()
    etat = Etat(cfg.etat)
    amorcage = not etat.existait and cfg.au_demarrage == "ignorer"
    print(f"Alerteur : InfluxDB {cfg.influx_url}, SMTP {cfg.smtp_hote}:{cfg.smtp_port}, "
          f"destinataires {', '.join(cfg.destinataires)}, passage toutes les {cfg.intervalle_s:g} s")
    while True:
        debut = time.time()
        try:
            cycle(cfg, etat, amorcage=amorcage)
            amorcage = False
        except Exception:  # le service ne doit jamais s'arrêter sur une erreur ponctuelle
            traceback.print_exc()
        time.sleep(max(0.0, cfg.intervalle_s - (time.time() - debut)))


if __name__ == "__main__":
    main()
