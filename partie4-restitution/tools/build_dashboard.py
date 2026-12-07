"""
Construit grafana/dashboards/maintenance-predictive.json (dashboard Grafana provisionné).

  python tools/build_dashboard.py

Modifier ce fichier plutôt que le JSON : le JSON est régénéré à partir d'ici.
Les measurements lus par chaque panneau sont décrits dans docs/format_influxdb.md.
"""
import json
import os

DS = {"type": "influxdb", "uid": "influxdb-maintenance"}
B = 'from(bucket: "${bucket}")\n  |> range(start: 0)\n'
_id = 0


def nid():
    global _id
    _id += 1
    return _id


def tgt(q):
    return [{"refId": "A", "datasource": DS, "query": q}]


def stat(title, q, grid, unit="none", decimals=None, steps=None, desc="", champ=""):
    fc = {"unit": unit, "color": {"mode": "thresholds"},
          "thresholds": {"mode": "absolute", "steps": steps or [{"color": "blue", "value": None}]}}
    if decimals is not None:
        fc["decimals"] = decimals
    return {
        "id": nid(), "type": "stat", "title": title, "description": desc, "datasource": DS,
        "gridPos": grid, "targets": tgt(q),
        "fieldConfig": {"defaults": fc, "overrides": []},
        "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": champ, "values": False},
                    "colorMode": "value", "graphMode": "none", "textMode": "value",
                    "justifyMode": "center", "orientation": "auto"},
    }


def kpi(title, field, x, **kw):
    q = B + f'  |> filter(fn: (r) => r._measurement == "kpi" and r._field == "{field}")\n  |> last()'
    return stat(title, q, {"x": x, "y": 1, "w": 6, "h": 4}, **kw)


def dernier(measurement, field):
    """Dernière valeur écrite, toutes séries confondues (le dernier calcul gagne)."""
    return (B + f'  |> filter(fn: (r) => r._measurement == "{measurement}" and r._field == "{field}")\n'
            '  |> group()\n  |> sort(columns: ["_time"], desc: true)\n  |> limit(n: 1)')


def rangee(title, y):
    return {"id": nid(), "type": "row", "title": title, "collapsed": False,
            "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}, "panels": []}


def periode():
    return B.replace("range(start: 0)", "range(start: v.timeRangeStart, stop: v.timeRangeStop)")


def derniere_prediction(measurement, field):
    """Lignes du dernier jour prédit seulement (sinon les disques retirés resteraient affichés)."""
    return ('dernier = from(bucket: "${bucket}")\n  |> range(start: 0)\n'
            f'  |> filter(fn: (r) => r._measurement == "{measurement}" and r._field == "{field}")\n'
            '  |> group()\n  |> sort(columns: ["_time"], desc: true)\n  |> limit(n: 1)\n'
            '  |> findRecord(fn: (key) => true, idx: 0)\n\n'
            'from(bucket: "${bucket}")\n  |> range(start: dernier._time)\n'
            f'  |> filter(fn: (r) => r._measurement == "{measurement}")\n'
            '  |> pivot(rowKey: ["_time", "device_id"], columnKey: ["_field"], valueColumn: "_value")\n'
            '  |> group()\n')


def timeseries(title, q, grid, draw="line", unit="none", desc="", legend=False, display=None, periode=None):
    defaults = {"unit": unit, "color": {"mode": "palette-classic"},
                "custom": {"drawStyle": draw, "lineWidth": 2, "fillOpacity": 80 if draw == "bars" else 15,
                           "showPoints": "never", "spanNulls": True}}
    if display:
        defaults["displayName"] = display
    panneau = {
        "id": nid(), "type": "timeseries", "title": title, "description": desc, "datasource": DS,
        "gridPos": grid, "targets": tgt(q),
        "fieldConfig": {"defaults": defaults, "overrides": []},
        "options": {"legend": {"showLegend": legend, "displayMode": "list", "placement": "bottom"},
                    "tooltip": {"mode": "multi" if legend else "single", "sort": "none"}},
    }
    if periode:  # les relevés de disques sont des dates passées : période propre au panneau
        panneau["timeFrom"] = periode
    return panneau


def barchart(title, q, grid, xfield, orientation="horizontal", unit="none", legend=False, desc="",
             transformations=None):
    return {
        "id": nid(), "type": "barchart", "title": title, "description": desc, "datasource": DS,
        "gridPos": grid, "targets": tgt(q), "transformations": transformations or [],
        "fieldConfig": {"defaults": {"unit": unit, "color": {"mode": "palette-classic"},
                                     "custom": {"fillOpacity": 85, "lineWidth": 0}},
                        "overrides": []},
        "options": {"orientation": orientation, "xField": xfield,
                    "showValue": "auto", "stacking": "none", "barWidth": 0.8, "groupWidth": 0.75,
                    "xTickLabelRotation": 0, "xTickLabelSpacing": 0,
                    "legend": {"showLegend": legend, "displayMode": "list", "placement": "bottom"},
                    "tooltip": {"mode": "multi", "sort": "none"}},
    }


def table(title, q, grid, rename, desc="", overrides=None):
    return {
        "id": nid(), "type": "table", "title": title, "description": desc, "datasource": DS,
        "gridPos": grid, "targets": tgt(q),
        "transformations": [{"id": "organize", "options": {"renameByName": rename}}],
        "fieldConfig": {"defaults": {"custom": {"align": "auto", "cellOptions": {"type": "auto"}}},
                        "overrides": overrides or []},
        "options": {"showHeader": True, "cellHeight": "sm", "footer": {"show": False}},
    }


SEUILS_AFR = [{"color": "green", "value": None}, {"color": "orange", "value": 2},
              {"color": "red", "value": 5}]

panels = [
    # ---------------- Vue d'ensemble des disques — SCRUM-39/40
    rangee("Disques — vue d'ensemble (SMART)", 0),
    kpi("Disques suivis", "nb_disques", 0, desc="Nombre de disques distincts dans les données SMART"),
    kpi("Pannes sur la période", "nb_pannes", 6,
        steps=[{"color": "green", "value": None}, {"color": "red", "value": 1}]),
    kpi("AFR global", "afr_pct", 12, unit="percent", decimals=2, steps=SEUILS_AFR,
        desc="Taux de panne annualisé = pannes / (jours-disque / 365) × 100"),
    kpi("Âge moyen à la panne", "age_moyen_panne_ans", 18, unit="suffix: ans", decimals=1,
        desc="Moyenne de smart_9 (heures de fonctionnement) le jour de la panne"),

    timeseries("Pannes par jour",
               B.replace("range(start: 0)", "range(start: v.timeRangeStart, stop: v.timeRangeStop)")
               + '  |> filter(fn: (r) => r._measurement == "pannes_jour" and r._field == "nb_pannes")\n'
                 '  |> aggregateWindow(every: v.windowPeriod, fn: sum, createEmpty: false)',
               {"x": 0, "y": 5, "w": 16, "h": 8}, draw="bars", periode="2y"),
    timeseries("Disques suivis par jour",
               B.replace("range(start: 0)", "range(start: v.timeRangeStart, stop: v.timeRangeStop)")
               + '  |> filter(fn: (r) => r._measurement == "pannes_jour" and r._field == "nb_disques")\n'
                 '  |> aggregateWindow(every: v.windowPeriod, fn: last, createEmpty: false)',
               {"x": 16, "y": 5, "w": 8, "h": 8}, periode="2y"),

    barchart("Disques avec compteur d'erreurs > 0 au dernier relevé",
             B + '  |> filter(fn: (r) => r._measurement == "smart_non_nul" and r._field == "valeur")\n'
                 '  |> last()\n  |> group()\n'
                 '  |> pivot(rowKey: ["attribut"], columnKey: ["groupe"], valueColumn: "_value")\n'
                 '  |> keep(columns: ["attribut", "sain", "panne"])\n'
                 '  |> sort(columns: ["attribut"])',
             {"x": 0, "y": 13, "w": 10, "h": 9}, "attribut", unit="percent", legend=True,
             desc="Part des disques dont le compteur SMART est non nul à leur dernier relevé",
             transformations=[{"id": "organize", "options": {"renameByName": {
                 "sain": "Disques sains", "panne": "Disques tombés en panne"}}}]),
    table("Taux de panne annualisé par modèle",
          B + '  |> filter(fn: (r) => r._measurement == "afr_modele")\n'
              '  |> last()\n  |> group()\n'
              '  |> pivot(rowKey: ["modele", "fabricant"], columnKey: ["_field"], valueColumn: "_value")\n'
              '  |> keep(columns: ["modele", "fabricant", "nb_disques", "jours_disque", "nb_pannes", "afr_pct"])\n'
              '  |> sort(columns: ["afr_pct"], desc: true)\n'
              '  |> limit(n: 15)',
          {"x": 10, "y": 13, "w": 14, "h": 9},
          {"modele": "Modèle", "fabricant": "Fabricant", "nb_disques": "Disques",
           "jours_disque": "Jours-disque", "nb_pannes": "Pannes", "afr_pct": "AFR (%)"},
          overrides=[{"matcher": {"id": "byName", "options": "AFR (%)"},
                      "properties": [{"id": "custom.cellOptions",
                                      "value": {"type": "color-background", "mode": "gradient"}},
                                     {"id": "thresholds",
                                      "value": {"mode": "absolute", "steps": SEUILS_AFR}},
                                     {"id": "color", "value": {"mode": "thresholds"}},
                                     {"id": "decimals", "value": 2}]}]),

    barchart("Attributs SMART critiques avant la panne (moyenne par jour restant)",
             B + '  |> filter(fn: (r) => r._measurement == "smart_avant_panne" and r._field != "nb_obs")\n'
                 '  |> last()\n  |> group()\n'
                 '  |> pivot(rowKey: ["rul_jours"], columnKey: ["_field"], valueColumn: "_value")\n'
                 '  |> map(fn: (r) => ({r with j: int(v: r.rul_jours)}))\n'
                 '  |> sort(columns: ["j"], desc: true)\n'
                 '  |> map(fn: (r) => ({r with rul_jours: "J-" + r.rul_jours}))\n'
                 '  |> drop(fn: (column) => column == "j")',
             {"x": 0, "y": 22, "w": 16, "h": 10}, "rul_jours", orientation="vertical", legend=True,
             desc="Pour les disques tombés en panne : valeur moyenne de chaque attribut SMART "
                  "N jours avant la panne (calcul RUL, SCRUM-40)",
             transformations=[{"id": "organize", "options": {"renameByName": {
                 "smart_5_raw": "5 · secteurs réalloués", "smart_187_raw": "187 · erreurs non corrigibles",
                 "smart_197_raw": "197 · secteurs en attente",
                 "smart_198_raw": "198 · secteurs non corrigibles"}}}]),
    table("Disques sains vs disques tombés en panne",
          B + '  |> filter(fn: (r) => r._measurement == "smart_reference" and r._field == "valeur")\n'
              '  |> last()\n  |> group()\n'
              '  |> pivot(rowKey: ["attribut"], columnKey: ["groupe"], valueColumn: "_value")\n'
              '  |> map(fn: (r) => ({r with ratio: if exists r.sain and exists r.panne and r.sain > 0.0'
              ' then r.panne / r.sain else 0.0}))\n'
              '  |> keep(columns: ["attribut", "sain", "panne", "ratio"])\n'
              '  |> sort(columns: ["attribut"])',
          {"x": 16, "y": 22, "w": 8, "h": 10},
          {"attribut": "Attribut SMART", "sain": "Sains (moy.)", "panne": "En panne (moy.)",
           "ratio": "Écart"},
          desc="Moyennes sur toutes les observations ; écart = en panne ÷ sains",
          overrides=[{"matcher": {"id": "byName", "options": "Écart"},
                      "properties": [{"id": "decimals", "value": 1}, {"id": "unit", "value": "suffix: ×"}]}]),

    # ---------------- Prédiction de panne des disques (M1, M2) — SCRUM-53/54/55
    rangee("Disques — prédiction de panne (M1, M2)", 32),
    stat("Disques en alerte (M2)", dernier("alertes_jour", "nb_alertes"), {"x": 0, "y": 33, "w": 6, "h": 4},
         steps=[{"color": "green", "value": None}, {"color": "red", "value": 1}],
         desc="Disques dont la RUL prédite est sous le seuil d'alerte, au dernier jour prédit"),
    stat("Seuil d'alerte : RUL prédite ≤", dernier("seuil_choisi", "seuil_jours"), {"x": 6, "y": 33, "w": 6, "h": 4},
         unit="suffix: jours", desc="Réglé par seuil_alerte.py (SCRUM-54) sur le jeu de test"),
    stat("Modèle M2 retenu", dernier("m2_retenu", "mae_panne") + '\n  |> keep(columns: ["modele"])',
         {"x": 12, "y": 33, "w": 6, "h": 4}, champ="/^modele$/",
         desc="Meilleur des 3 modèles comparés par m2_rul.py (SCRUM-53)"),
    stat("Erreur moyenne près de la panne", dernier("m2_retenu", "mae_panne"), {"x": 18, "y": 33, "w": 6, "h": 4},
         unit="suffix: jours", decimals=1,
         desc="MAE du modèle retenu sur les disques tombés en panne du jeu de test"),

    table("Disques en alerte — RUL prédite (M2)",
          derniere_prediction("predictions_rul", "rul_predit")
          + '  |> filter(fn: (r) => r.alerte == 1)\n'
            '  |> keep(columns: ["device_id", "model", "rul_predit", "explication", "_time"])\n'
            '  |> sort(columns: ["rul_predit"])\n'
            '  |> limit(n: 50)',
          {"x": 0, "y": 37, "w": 12, "h": 10},
          {"device_id": "Disque", "model": "Modèle", "rul_predit": "RUL prédite (jours)",
           "explication": "Pourquoi", "_time": "Jour"},
          desc="Disques à remplacer en priorité : RUL prédite sous le seuil, la plus courte en haut",
          overrides=[{"matcher": {"id": "byName", "options": "RUL prédite (jours)"},
                      "properties": [{"id": "custom.cellOptions",
                                      "value": {"type": "color-background", "mode": "basic"}},
                                     {"id": "thresholds", "value": {"mode": "absolute", "steps": [
                                         {"color": "red", "value": None}, {"color": "orange", "value": 3},
                                         {"color": "yellow", "value": 7}]}},
                                     {"id": "color", "value": {"mode": "thresholds"}},
                                     {"id": "decimals", "value": 1}]}]),
    table("Disques les plus à risque — probabilité de panne sous 7 jours (M1)",
          derniere_prediction("predictions_panne", "proba_panne_7j")
          + '  |> keep(columns: ["device_id", "model", "proba_panne_7j", "alerte", "explication"])\n'
            '  |> sort(columns: ["proba_panne_7j"], desc: true)\n'
            '  |> limit(n: 20)',
          {"x": 12, "y": 37, "w": 12, "h": 10},
          {"device_id": "Disque", "model": "Modèle", "proba_panne_7j": "Probabilité de panne (7 j)",
           "alerte": "Alerte M1", "explication": "Pourquoi (SHAP)"},
          desc="Écrit par le modèle M1 de la partie 2 (measurement predictions_panne)",
          overrides=[{"matcher": {"id": "byName", "options": "Probabilité de panne (7 j)"},
                      "properties": [{"id": "unit", "value": "percentunit"}, {"id": "min", "value": 0},
                                     {"id": "max", "value": 1},
                                     {"id": "custom.cellOptions", "value": {"type": "gauge", "mode": "basic"}},
                                     {"id": "thresholds", "value": {"mode": "absolute", "steps": [
                                         {"color": "green", "value": None}, {"color": "orange", "value": 0.3},
                                         {"color": "red", "value": 0.6}]}},
                                     {"id": "color", "value": {"mode": "thresholds"}}]}]),

    timeseries("Disques en alerte par jour (M2)",
               periode() + '  |> filter(fn: (r) => r._measurement == "alertes_jour" and r._field == "nb_alertes")\n'
                           '  |> aggregateWindow(every: v.windowPeriod, fn: max, createEmpty: false)',
               {"x": 0, "y": 47, "w": 8, "h": 9}, draw="bars", periode="2y"),
    table("Comparaison des 3 modèles de RUL (M2)",
          B + '  |> filter(fn: (r) => r._measurement == "m2_comparaison")\n'
              '  |> last()\n  |> group()\n'
              '  |> pivot(rowKey: ["modele"], columnKey: ["_field"], valueColumn: "_value")\n'
              '  |> keep(columns: ["modele", "mae_panne", "mae_7j", "rmse", "r2", "duree_s", "retenu"])\n'
              '  |> sort(columns: ["mae_panne"])',
          {"x": 8, "y": 47, "w": 8, "h": 9},
          {"modele": "Modèle", "mae_panne": "MAE panne (j)", "mae_7j": "MAE ≤ 7 j", "rmse": "RMSE (j)",
           "r2": "R²", "duree_s": "Entraînement (s)", "retenu": "Retenu"},
          desc="Erreurs en jours sur le jeu de test (disques jamais vus à l'entraînement)",
          overrides=[{"matcher": {"id": "byName", "options": "Retenu"},
                      "properties": [{"id": "mappings", "value": [{"type": "value", "options": {
                          "1": {"text": "✓", "color": "green", "index": 0},
                          "0": {"text": "", "index": 1}}}]}]}]),
    barchart("Précision et rappel selon le seuil d'alerte",
             B + '  |> filter(fn: (r) => r._measurement == "seuil_alerte" and '
                 '(r._field == "precision" or r._field == "rappel" or r._field == "f2"))\n'
                 '  |> last()\n  |> group()\n'
                 '  |> pivot(rowKey: ["seuil"], columnKey: ["_field"], valueColumn: "_value")\n'
                 '  |> map(fn: (r) => ({r with j: int(v: r.seuil)}))\n'
                 '  |> sort(columns: ["j"])\n'
                 '  |> keep(columns: ["seuil", "precision", "rappel", "f2"])',
             {"x": 16, "y": 47, "w": 8, "h": 9}, "seuil", orientation="vertical", unit="percent", legend=True,
             desc="Pour chaque seuil (jours) : précision et rappel des alertes sur le jeu de test (SCRUM-54)",
             transformations=[{"id": "organize", "options": {"renameByName": {
                 "precision": "Précision", "rappel": "Rappel", "f2": "F2"}}}]),

    # ---------------- Réseau — M3 (partie 3)
    rangee("Réseau — anomalies (M3)", 56),
    timeseries("Anomalies détectées (tous équipements)",
               periode() + '  |> filter(fn: (r) => r._measurement == "anomalies_reseau" and r._field == "anomalie")\n'
                           '  |> group()\n'
                           '  |> aggregateWindow(every: v.windowPeriod, fn: sum, createEmpty: false)',
               {"x": 0, "y": 57, "w": 16, "h": 8}, draw="bars",
               desc="Écrit par le modèle M3 de la partie 3 (measurement anomalies_reseau)"),
    table("Équipements les plus souvent anormaux",
          periode() + '  |> filter(fn: (r) => r._measurement == "anomalies_reseau" and r._field == "anomalie")\n'
                      '  |> group(columns: ["device_id"])\n  |> sum()\n  |> group()\n'
                      '  |> filter(fn: (r) => r._value > 0)\n'
                      '  |> sort(columns: ["_value"], desc: true)\n  |> limit(n: 10)',
          {"x": 16, "y": 57, "w": 8, "h": 8}, {"device_id": "Équipement", "_value": "Anomalies"}),

    # ---------------- Logs syslog — M4 (partie 1)
    rangee("Logs syslog — familles d'incidents (M4)", 65),
    barchart("Messages par famille d'incidents",
             periode()
             + '  |> filter(fn: (r) => r._measurement == "incidents_syslog" and r._field == "nb_messages")\n'
               '  |> group(columns: ["famille"])\n  |> sum()\n  |> group()\n'
               '  |> keep(columns: ["famille", "_value"])\n'
               '  |> sort(columns: ["_value"], desc: true)\n'
               '  |> rename(columns: {_value: "Messages"})',
             {"x": 0, "y": 66, "w": 8, "h": 8}, "famille",
             desc="Écrit par le modèle M4 de la partie 1 (measurement incidents_syslog)"),
    timeseries("Familles d'incidents dans le temps",
               periode()
               + '  |> filter(fn: (r) => r._measurement == "incidents_syslog" and r._field == "nb_messages")\n'
                 '  |> group(columns: ["famille"])\n'
                 '  |> aggregateWindow(every: v.windowPeriod, fn: sum, createEmpty: false)',
               {"x": 8, "y": 66, "w": 16, "h": 8}, draw="bars", legend=True, display="${__field.labels.famille}"),

    {"id": nid(), "type": "text", "title": "Lecture des indicateurs",
     "gridPos": {"x": 0, "y": 74, "w": 24, "h": 8},
     "options": {"mode": "markdown", "content": (
         "**AFR** (taux de panne annualisé) = pannes ÷ (jours-disque ÷ 365) × 100.\n\n"
         "**RUL** (jours restants avant la panne) : étiquette calculée pour chaque disque tombé en panne "
         "(J-0 = jour de la panne). **M2** prédit cette RUL à partir des compteurs SMART ; un disque passe "
         "**en alerte** quand sa RUL prédite descend sous le seuil réglé sur le jeu de test (SCRUM-54).\n\n"
         "**M1** (partie 2) donne la probabilité de panne sous 7 jours, **M3** (partie 3) signale les "
         "comportements anormaux des équipements réseau, **M4** (partie 1) regroupe les logs syslog "
         "en familles d'incidents.\n\n"
         "Chaque nouvelle alerte part **par e-mail en moins d'une minute**, avec son explication "
         "(rangée du haut ; boîte de démonstration : http://localhost:8025).\n\n"
         "Les panneaux de disques couvrent les **2 dernières années** (relevés Backblaze rejoués) ; "
         "le reste suit la période choisie en haut à droite.\n\n"
         "Format des données attendues par chaque panneau : `docs/format_influxdb.md`.")}},
]

ALERTES = 'from(bucket: "${bucket}")\n  |> range(start: -24h)\n' \
    '  |> filter(fn: (r) => r._measurement == "alertes_envoyees" and r._field == "{champ}")\n  |> group()\n'
SEUIL_MINUTE = [{"color": "green", "value": None}, {"color": "red", "value": 60}]
alertes = [
    rangee("Alertes e-mail (SCRUM-66) — dernières 24 h", 0),
    stat("Alertes envoyées", ALERTES.replace("{champ}", "nb") + "  |> sum()", {"x": 0, "y": 1, "w": 4, "h": 4},
         desc="E-mails d'alerte envoyés par le service alerteur (tous modèles)"),
    stat("Délai médian détection → e-mail", ALERTES.replace("{champ}", "delai_s") + "  |> median()",
         {"x": 4, "y": 1, "w": 4, "h": 4}, unit="s", decimals=0, steps=SEUIL_MINUTE,
         desc="Entre le calcul par le pipeline et l'envoi de l'e-mail. Objectif : moins d'une minute"),
    stat("Délai maximal", ALERTES.replace("{champ}", "delai_s") + "  |> max()",
         {"x": 8, "y": 1, "w": 4, "h": 4}, unit="s", decimals=0, steps=SEUIL_MINUTE),
    barchart("Alertes envoyées par modèle",
             'from(bucket: "${bucket}")\n  |> range(start: -24h)\n'
             '  |> filter(fn: (r) => r._measurement == "alertes_envoyees" and r._field == "nb")\n'
             '  |> group(columns: ["modele"])\n  |> sum()\n  |> group()\n'
             '  |> keep(columns: ["modele", "_value"])\n  |> rename(columns: {_value: "Alertes"})',
             {"x": 0, "y": 5, "w": 12, "h": 4}, "modele"),
    table("Dernières alertes envoyées",
          'from(bucket: "${bucket}")\n  |> range(start: -24h)\n'
          '  |> filter(fn: (r) => r._measurement == "alertes_envoyees" and r._field != "nb")\n'
          '  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")\n'
          '  |> group()\n  |> sort(columns: ["_time"], desc: true)\n  |> limit(n: 20)\n'
          '  |> keep(columns: ["_time", "modele", "equipement", "titre", "explication", "delai_s"])',
          {"x": 12, "y": 1, "w": 12, "h": 8},
          {"_time": "Envoyé", "modele": "Modèle", "equipement": "Équipement", "titre": "Alerte",
           "explication": "Pourquoi", "delai_s": "Délai (s)"},
          desc="Contenu des e-mails envoyés (boîte de démonstration : http://localhost:8025)",
          overrides=[{"matcher": {"id": "byName", "options": "Délai (s)"},
                      "properties": [{"id": "decimals", "value": 0},
                                     {"id": "custom.cellOptions", "value": {"type": "color-text"}},
                                     {"id": "thresholds", "value": {"mode": "absolute", "steps": SEUIL_MINUTE}},
                                     {"id": "color", "value": {"mode": "thresholds"}}]}]),
]
for p in panels:
    p["gridPos"]["y"] += 9
panels = alertes + panels

dashboard = {
    "id": None, "uid": "maintenance-predictive",
    "title": "Maintenance prédictive",
    "tags": ["maintenance", "smart", "reseau", "syslog"],
    "timezone": "browser", "editable": True, "graphTooltip": 1,
    "schemaVersion": 39, "version": 3, "refresh": "10s",
    "time": {"from": "now-1h", "to": "now"},
    "annotations": {"list": []},
    "templating": {"list": [{"name": "bucket", "label": "Bucket InfluxDB", "type": "textbox",
                             "query": "maintenance",
                             "current": {"text": "maintenance", "value": "maintenance"},
                             "hide": 0}]},
    "panels": panels,
}

SORTIE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "grafana", "dashboards",
                      "maintenance-predictive.json")
with open(SORTIE, "w", encoding="utf-8") as f:
    json.dump(dashboard, f, ensure_ascii=False, indent=2)
    f.write("\n")
print(len(panels), "panneaux")
