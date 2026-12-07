"""Tests des alertes e-mail (SCRUM-66) — lancer avec : pytest partie4-restitution/tests"""

import os
import sys

ICI = os.path.dirname(__file__)
os.environ["CODE_INFLUX"] = os.path.join(ICI, "..", "spark")
sys.path.insert(0, os.path.join(ICI, "..", "alertes"))
import alerteur as al  # noqa: E402

CSV = (",result,table,_time,device_id,model,alerte,rul_predit,explication,detecte_a\n"
       ",_result,0,2026-04-18T00:00:00Z,ZA1,ST12000NM0008,1,4.5,secteurs réalloués : 128 (+96 en 7 j),1796557200\n"
       "\n"
       ",result,table,_time,device_id,alerte,rul_predit\n"
       ",_result,1,2026-04-18T00:00:00Z,ZA2,1,2.0\n")


def test_lire_csv_flux_plusieurs_tableaux():
    lignes = al.lire_csv_flux(CSV)
    assert [r["device_id"] for r in lignes] == ["ZA1", "ZA2"]
    assert lignes[0]["explication"].startswith("secteurs réalloués")
    assert "model" not in lignes[1]


def test_alerte_m2_expliquee():
    a = al.alertes_m2(al.lire_csv_flux(CSV), seuil=8)[0]
    assert a.titre == "panne prévue dans 4,5 jours"
    assert a.pourquoi == "secteurs réalloués : 128 (+96 en 7 j)"
    assert a.details["Seuil d'alerte"] == "8 jours" and a.reference == 1796557200


def test_explication_m3_sans_texte_du_modele():
    assert "interface" in al.explication_m3({"alerte_regle": "1"})
    texte = al.explication_m3({"ecart_cpu": "4", "ecart_in": "2.5", "ecart_out": "0.1"})
    assert texte.startswith("trafic entrant à +250 %")


def test_m4_seulement_les_familles_critiques():
    lignes = [{"_time": "2026-12-06T10:41:00Z", "device_id": "R1", "famille": "Voisinage OSPF", "nb_messages": "3"},
              {"_time": "2026-12-06T10:41:00Z", "device_id": "R1", "famille": "Configuration", "nb_messages": "9"}]
    alertes = al.alertes_m4(lignes, al.FAMILLES_CRITIQUES.split(","))
    assert len(alertes) == 1 and "3 messages" in alertes[0].pourquoi
    assert alertes[0].reference == al._instant("2026-12-06T10:41:00Z")  # pas de detecte_a : heure du point


def test_anti_doublon(tmp_path):
    etat = al.Etat(str(tmp_path / "etat.json"))
    a = al.alertes_m2(al.lire_csv_flux(CSV))[0]
    assert etat.nouvelle(a, 1000, relance_s=3600, envoyer=False) is False     # démarrage : noté, pas envoyé
    assert etat.nouvelle(a, 1010, relance_s=3600) is False                    # même point
    a.point = "2026-04-19T00:00:00Z"
    assert etat.nouvelle(a, 1020, relance_s=3600) is True                     # nouveau jour, jamais envoyé
    a.point = "2026-04-20T00:00:00Z"
    assert etat.nouvelle(a, 1030, relance_s=3600) is False                    # trop tôt pour relancer
    etat.sauver()
    assert al.Etat(str(tmp_path / "etat.json")).existait


def test_cycle_envoie_un_mail_explique(tmp_path, monkeypatch):
    cfg = al.Config(etat=str(tmp_path / "etat.json"))
    points = []
    monkeypatch.setattr(al, "ecrire_influx", lambda lignes, *a: points.extend(lignes))

    def requete(cfg, flux):
        if "predictions_rul" in flux:
            return al.lire_csv_flux(CSV)
        if "seuil_choisi" in flux:
            return [{"_value": "8"}]
        return []

    mails = []
    envoyees = al.cycle(cfg, al.Etat(cfg.etat), requete=requete, envoyer=lambda c, m: mails.append(m),
                        horloge=lambda: 1796557212)
    assert len(envoyees) == 2 and len(mails) == 1
    corps = mails[0].get_body(("plain",)).get_content()
    assert mails[0]["Subject"] == "[Alerte M2] 2 équipements : durée de vie restante"
    assert "Pourquoi : secteurs réalloués : 128 (+96 en 7 j)" in corps and "(12 s)" in corps
    assert any(p.startswith("alertes_envoyees,equipement=Disque\\ ZA1,modele=M2 delai_s=12.0") for p in points)
    # Passage suivant : rien de nouveau, aucun e-mail
    assert al.cycle(cfg, al.Etat(cfg.etat), requete=requete, envoyer=lambda c, m: mails.append(m),
                    horloge=lambda: 1796557222) == []


def test_envoi_smtp_starttls(monkeypatch):
    appels = []

    class FauxSMTP:
        def __init__(self, hote, port, timeout):
            appels.append(("connexion", hote, port))

        def __enter__(self):
            return self

        def __exit__(self, *a):
            pass

        def starttls(self, context):
            appels.append(("starttls",))

        def login(self, u, p):
            appels.append(("login", u))

        def send_message(self, m):
            appels.append(("envoi", m["Subject"]))

    monkeypatch.setattr(al.smtplib, "SMTP", FauxSMTP)
    cfg = al.Config(smtp_hote="smtp.gmail.com", smtp_port=587, smtp_tls="starttls",
                    smtp_utilisateur="equipe@gmail.com", smtp_mot_de_passe="x")
    a = al.alertes_m2(al.lire_csv_flux(CSV))[:1]
    al.envoyer_mail(cfg, al.composer(a, cfg, 1796557212))
    assert [x[0] for x in appels] == ["connexion", "starttls", "login", "envoi"]
