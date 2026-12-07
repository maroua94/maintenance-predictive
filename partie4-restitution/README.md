# Partie 4 — Restitution & Dashboard (Hamza)

Calcul des étiquettes, des statistiques de pannes et de la durée de vie restante des disques (M2) avec **Spark**, stockage dans **InfluxDB**, affichage dans **Grafana**, et **alertes e-mail expliquées** envoyées en moins d'une minute.

Responsable : Hamza El Ouskini

---

## Architecture

~~~text
 Kafka servers-smart → HDFS /data/smart/clean (partie 2)
                              │
                              ▼
        spark/rul_label.py (SCRUM-40)      → HDFS /data/smart/rul
                              │
                              ▼
        spark/failure_stats.py (SCRUM-39)  → InfluxDB, bucket "maintenance"
        spark/m2_rul.py        (SCRUM-53)  → meilleur modèle RUL  hdfs /models/m2_rul
        spark/seuil_alerte.py  (SCRUM-54)  → seuil d'alerte        hdfs /models/seuil_alerte

 Temps réel (SCRUM-67) : Kafka → pipeline_streaming.py --m2 → spark/m2_streaming.py
                         (modèle et seuil lus dans HDFS)   → predictions_rul, alertes_jour → InfluxDB
                                                   │      ▲ M1 (partie 2), M3 (partie 3), M4 (partie 1)
                                                   │      │ voir docs/format_influxdb.md
                    ┌──────────────────────────────┴──────────────────────────────┐
                    ▼                                                             ▼
   Grafana : dashboard « Maintenance prédictive »          alertes/alerteur.py (SCRUM-66), toutes les 10 s
   (SCRUM-19, 55, 67)                                       → e-mail expliqué (Mailpit ou Gmail)
                                                            → alertes_envoyees → InfluxDB
~~~

| Élément | Fichier | Ticket |
|---|---|---|
| InfluxDB 2.7.12 + Grafana 13.3.0 | `docker-compose.yml` | SCRUM-18 |
| Datasource et dossier de dashboards créés au démarrage | `grafana/provisioning/` | SCRUM-18 |
| Dashboard Grafana (5 rangées, 29 panneaux), page d'accueil de Grafana | `grafana/dashboards/maintenance-predictive.json` | SCRUM-19, 55, 67 |
| Générateur du dashboard (à modifier plutôt que le JSON) | `tools/build_dashboard.py` | SCRUM-55 |
| Branchement sur le réseau du cluster | `docker-compose.cluster.yml` | SCRUM-38 |
| Étiquette RUL (jours restants avant la panne) | `spark/rul_label.py` | SCRUM-40 |
| Statistiques de pannes en Spark SQL → InfluxDB | `spark/failure_stats.py` | SCRUM-39 |
| M2 : comparaison de 3 modèles de RUL (Spark MLlib) | `spark/m2_rul.py`, `spark/features.py` | SCRUM-53 |
| Réglage du seuil d'alerte | `spark/seuil_alerte.py` | SCRUM-54 |
| Prédiction M2 + alertes expliquées → InfluxDB (lot) | `spark/predire_rul.py` | SCRUM-54, SCRUM-55 |
| M2 dans le job Spark Streaming (`--m2`) | `spark/m2_streaming.py` | SCRUM-67 |
| Entraînement de M2 et publication dans HDFS | `scripts/entrainer_m2.sh` | SCRUM-67 |
| Alertes e-mail expliquées + boîte Mailpit | `alertes/alerteur.py`, `docker-compose.yml` | SCRUM-66 |
| Lecture et format commun, configuration Spark | `spark/commun.py` | — |
| Écriture InfluxDB, réutilisable par les autres parties | `spark/influx.py` | SCRUM-55 |
| Jeu de données de test au format Backblaze | `tools/generate_sample_smart.py` | — |
| Tests (RUL, format commun, InfluxDB, variables M2, seuil, alertes e-mail) | `tests/` | — |

Les versions sont figées, comme pour le cluster. On utilise InfluxDB 2 parce que, depuis mai 2026, l'étiquette `influxdb:latest` désigne InfluxDB 3, dont l'API est différente.

---

## Lancer InfluxDB et Grafana

**Avec toute la plateforme (sprint 4, recommandé)** : depuis la racine du dépôt, `docker compose up -d` démarre aussi InfluxDB, Grafana, Mailpit et le service d'alertes.

**Seuls, en local (SCRUM-18)**

```bash
cd partie4-restitution
cp .env.example .env        # facultatif : sinon les identifiants par défaut du compose sont utilisés
docker compose up -d
docker compose ps           # influxdb doit être "healthy"
```

**Avec le cluster de la partie 1 (SCRUM-38)**

```bash
cd partie1-infra && docker compose up -d && cd ..
cd partie4-restitution
docker compose -f docker-compose.yml -f docker-compose.cluster.yml up -d
docker exec spark-master python3 -c "import urllib.request; print(urllib.request.urlopen('http://influxdb:8086/health').read())"
```

Résultat attendu : `"status":"pass"`. Spark voit alors InfluxDB.

---

## Ports et adresses

| Service | Depuis ta machine | Depuis un conteneur du cluster |
|---|---|---|
| InfluxDB | http://localhost:8086 | `http://influxdb:8086` |
| Grafana | http://localhost:3000 | `http://grafana:3000` |
| Mailpit (e-mails d'alerte reçus) | http://localhost:8025 | SMTP `mailpit:1025` |

Identifiants par défaut (à changer dans `.env`) :

| Service | Valeur |
|---|---|
| InfluxDB | utilisateur `admin`, org `ensa`, bucket `maintenance`, token `maintenance-token-dev` |
| Grafana | utilisateur `admin`, mot de passe `admin` (consultation possible sans compte) |

---

## Lancer les jobs Spark dans le cluster

```bash
docker cp partie4-restitution/spark spark-master:/opt/spark/work-dir/partie4

# SCRUM-40 : étiquette RUL
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  /opt/spark/work-dir/partie4/rul_label.py

# SCRUM-39 : statistiques -> InfluxDB (+ copie CSV dans HDFS)
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  /opt/spark/work-dir/partie4/failure_stats.py \
  --influx-token maintenance-token-dev --sortie-stats hdfs://namenode:9000/data/smart/stats
```

| Option | Défaut | Rôle |
|---|---|---|
| `--entree` (RUL) | `hdfs://namenode:9000/data/smart/clean` | relevés SMART nettoyés par la partie 2 |
| `--sortie` (RUL) | `hdfs://namenode:9000/data/smart/rul` | Parquet partitionné par date |
| `--plafond` | `30` | RUL maximum, à garder bien plus court que la période couverte |
| `--entree` (stats) | `hdfs://namenode:9000/data/smart/rul` | sortie du job RUL |
| `--format` | `parquet` | `csv` (Backblaze brut) ou `json` (messages Kafka) aussi acceptés |
| `--no-influx` | — | calcule et affiche sans écrire dans InfluxDB |

Les jobs n'ont besoin d'aucune bibliothèque en plus : l'écriture dans InfluxDB passe par son API HTTP.

**Sprint 3 : M2, seuil, alertes**

Les modèles Spark MLlib ont besoin de `numpy` sur le master. Il suffit de l'installer une fois :

```bash
docker exec -u root spark-master pip install numpy==1.26.4
# si pip est absent : docker exec -u root spark-master bash -c "apt-get update && apt-get install -y python3-numpy"
```

```bash
docker cp partie4-restitution/spark/. spark-master:/opt/spark/work-dir/partie4/
S="docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077"

$S /opt/spark/work-dir/partie4/m2_rul.py       --influx-token maintenance-token-dev   # SCRUM-53
$S /opt/spark/work-dir/partie4/seuil_alerte.py --influx-token maintenance-token-dev   # SCRUM-54
$S /opt/spark/work-dir/partie4/predire_rul.py  --influx-token maintenance-token-dev   # alertes -> dashboard
```

Ordre à respecter : `rul_label.py` → `m2_rul.py` → `seuil_alerte.py` → `predire_rul.py`.

---

## M2 en temps réel (SCRUM-67)

Le job Spark Streaming de la partie 1 prédit la RUL de chaque disque dès que son relevé arrive dans Kafka (option `--m2`, active dans le `docker-compose.yml` racine). Pour chaque lot (toutes les 10 s) :

1. Le job relit dans HDFS les 7 jours précédents des mêmes disques, car les variables de M2 portent sur 7 relevés.
2. Il prédit la RUL, applique le seuil d'alerte et explique chaque alerte : les compteurs SMART en hausse, par exemple « secteurs réalloués : 128 (+96 en 7 j) ».
3. Il écrit `predictions_rul` (avec `explication` et `detecte_a`, l'heure du calcul) et `alertes_jour` dans InfluxDB.

Le modèle n'est pas dans le dépôt : il faut l'entraîner une fois, puis le publier dans HDFS.

```bash
docker compose up -d                                   # plateforme lancée
pip install -r partie4-restitution/spark/requirements.txt
./partie4-restitution/scripts/entrainer_m2.sh          # données : ~/data/backblaze/clean (12 mois, partie 2)
docker logs -f streaming                               # « M2 actif : alerte si RUL prédite <= N j »
```

Le script enchaîne `rul_label.py`, `m2_rul.py` et `seuil_alerte.py`, copie le modèle et le seuil dans `hdfs:///models/`, puis redémarre le conteneur `streaming`. Tant que le modèle n'est pas publié, le job affiche « M2 désactivé » et le reste du pipeline (HDFS, M4) continue normalement.

Pour la démo, on rejoue avril 2026 (partie 2, `rejeu_backblaze.py`). Il est postérieur aux 12 mois d'entraînement, donc le modèle n'a jamais vu ces données.

L'image du conteneur `streaming` est construite à partir de `partie1-infra/streaming/Dockerfile`, qui ajoute numpy, nécessaire à M2. Les bibliothèques de M1 et M3 se rajoutent au même endroit.

---

## Alertes e-mail expliquées (SCRUM-66)

Le service `alerteur` (`alertes/alerteur.py`, Python sans dépendance) lit InfluxDB **toutes les 10 secondes** et envoie un e-mail pour chaque nouvelle alerte :

| Modèle | Source InfluxDB | Déclencheur |
|---|---|---|
| M1 | `predictions_panne` | `alerte = 1` (probabilité de panne sous 7 jours au-dessus du seuil) |
| M2 | `predictions_rul` | `alerte = 1` (RUL prédite sous le seuil) |
| M3 | `anomalies_reseau` | `anomalie = 1` |
| M4 | `incidents_syslog` | messages d'une famille critique (interface, OSPF, redémarrage, CPU/mémoire, sécurité) |

Chaque e-mail répond à quatre questions :
- **Quoi** : l'équipement et la prédiction.
- **Pourquoi** : le champ `explication` écrit par le modèle (causes SHAP pour M1, compteurs SMART en hausse pour M2), ou à défaut une explication tirée des valeurs (écarts CPU et trafic pour M3, famille et nombre de messages pour M4).
- **Que faire** : l'action recommandée, avec les commandes Cisco utiles.
- **Quand** : le délai entre le calcul par le pipeline (`detecte_a`) et l'envoi.

Exemple réel (essai local) :

```text
[Alerte M2] Disque ZA9 : panne prévue dans 3,5 jours
  Pourquoi : secteurs réalloués : 128 (+96 en 7 j) ; erreurs non corrigibles : 14 (+14 en 7 j)
  Que faire : Sauvegarder les données et remplacer le disque avant la date prévue.
  Durée de vie restante prédite : 3,5 jours · Seuil d'alerte : 8 jours
  Quand : détecté par le pipeline à 11:43:30 UTC · e-mail envoyé à 11:43:36 UTC (7 s)
```

**Moins d'une minute** : le streaming calcule toutes les 10 s et l'alerteur lit toutes les 10 s, soit environ 20 s au pire, plus le temps de calcul du lot. Chaque envoi est écrit dans InfluxDB (`alertes_envoyees`), et la rangée du haut du dashboard affiche le délai médian et le délai maximal, en rouge à partir de 60 s.

**Anti-doublon** : un équipement n'est réalerté par le même modèle qu'après 6 h (`ALERTES_RELANCE_MIN`). Au premier démarrage, les alertes déjà présentes sont notées sans envoyer d'e-mail. Les alertes d'un même modèle détectées au même passage sont regroupées dans un seul e-mail (20 au maximum).

**Où arrivent les e-mails**

| Cas | Réglage |
|---|---|
| Démo (par défaut) | Mailpit : tous les e-mails sont visibles sur http://localhost:8025, sans compte |
| Vrais e-mails (Gmail) | Dans `partie4-restitution/.env` : `SMTP_HOTE=smtp.gmail.com`, `SMTP_PORT=587`, `SMTP_TLS=starttls`, `SMTP_UTILISATEUR`, `SMTP_MOT_DE_PASSE` (un *mot de passe d'application* Google, pas celui du compte) et `ALERTES_DESTINATAIRES`. Puis `docker compose up -d alerteur` |

Suivre le service : `docker logs -f alerteur` (une ligne par e-mail, avec le délai).

---

## Données attendues en entrée

Les jobs lisent le format commun du projet ([`docs/format_json.md`](../docs/format_json.md)), sous trois formes possibles : le Parquet aplati de la partie 2, les messages Kafka (`metrics.*` et `meta.*`) ou les CSV Backblaze bruts.

| Colonne | Format commun | CSV Backblaze |
|---|---|---|
| identifiant du disque | `device_id` | `serial_number` |
| jour | `date`, `event_time` ou `timestamp` | `date` |
| panne ce jour (0/1) | `label` | `failure` |
| modèle | `model` ou `meta.model` | `model` |
| attributs SMART | `smart_5_raw`, `smart_9_raw`, `smart_187_raw`, `smart_194_raw`, `smart_197_raw`, `smart_198_raw` | idem |

Les attributs sont ceux qu'a retenus la partie 2 (SCRUM-14). Si l'un d'eux manque, il est simplement ignoré.

---

## M2 : durée de vie restante (SCRUM-53)

| Modèle | Idée |
|---|---|
| Régression linéaire | référence simple et rapide |
| Forêt aléatoire | beaucoup d'arbres en parallèle, robuste |
| Gradient boosting (GBT) | arbres en série, chacun corrige le précédent |

- **Cible** : `rul_plafonne`, c'est-à-dire les jours restants avant la panne, plafonnés (SCRUM-40).
- **Variables** (`features.py`) : pour chaque compteur SMART 5, 187, 197 et 198, sa valeur du jour, sa moyenne et sa hausse sur 7 jours. S'y ajoutent l'âge (smart_9) et la température (smart_194).
- **Test sur des disques jamais vus** : 20 % des disques sont gardés entiers pour le test. Si on mélangeait les jours d'un même disque, le score serait trop optimiste.
- **Rééquilibrage** : les disques en panne sont rares. L'entraînement garde toutes leurs lignes et seulement `--ratio-sains` (3) fois plus de lignes saines.
- **Choix du modèle** : la plus petite **MAE sur les disques tombés en panne**, c'est-à-dire l'erreur moyenne en jours là où l'alerte compte. En cas d'égalité, on départage avec la RMSE.

| Sortie | Emplacement |
|---|---|
| meilleur modèle (PipelineModel) + description JSON | `hdfs://namenode:9000/models/m2_rul` et `.../m2_rul_meta` |
| prédictions du jeu de test | `hdfs://namenode:9000/data/smart/m2_predictions_test` |
| comparaison | InfluxDB `m2_comparaison`, `m2_retenu` |

## Seuil d'alerte (SCRUM-54)

Un disque est **en alerte** quand sa RUL prédite est inférieure ou égale au seuil. `seuil_alerte.py` teste les seuils de 1 à 30 jours sur le jeu de test et calcule pour chacun :

| Mesure | Signification |
|---|---|
| précision | parmi les jours en alerte, part où le disque tombe vraiment en panne dans les 7 jours |
| rappel | parmi les jours à moins de 7 jours d'une panne, part qui étaient en alerte |
| F2 | combine les deux, avec le rappel qui compte double |
| disques détectés | part des disques en panne alertés dans les 7 jours avant la panne |
| fausses alertes | part des disques sains qui ont eu au moins une alerte |
| anticipation | nombre médian de jours entre la première alerte et la panne |

Le seuil retenu est celui qui **maximise F2**, car rater une panne coûte plus cher qu'une fausse alerte. On peut changer ce critère avec `--critere f1`. Le résultat est écrit en JSON dans `hdfs://namenode:9000/models/seuil_alerte`, puis utilisé par `predire_rul.py`.

---

## Étiquette RUL (SCRUM-40)

| Colonne ajoutée | Signification |
|---|---|
| `date_panne` | date de la prochaine panne du disque, null s'il ne tombe pas en panne |
| `rul_jours` | jours restants avant la panne, 0 le jour de la panne |
| `rul_plafonne` | RUL limité à `--plafond`. Un disque sain encore observé au moins `--plafond` jours reçoit cette valeur ; sinon null (ligne censurée) |

L'étiquette « panne dans 7 jours » de la partie 2 (SCRUM-34) correspond à `rul_jours <= 7`.

---

## Measurements InfluxDB (SCRUM-39)

| Measurement | Tags | Champs |
|---|---|---|
| `kpi` | — | `nb_disques`, `nb_pannes`, `jours_disque`, `afr_pct`, `age_moyen_panne_ans` |
| `pannes_jour` | — | `nb_disques`, `nb_pannes`, `taux_pannes_pct` (un point par jour) |
| `afr_modele` | `modele`, `fabricant` | `nb_disques`, `jours_disque`, `nb_pannes`, `afr_pct` |
| `smart_reference` | `attribut`, `groupe` (sain / panne) | `valeur` (moyenne) |
| `smart_non_nul` | `attribut`, `groupe` | `valeur` (% de disques avec compteur > 0 au dernier relevé) |
| `smart_avant_panne` | `rul_jours` | `smart_5_raw`, `smart_187_raw`, `smart_197_raw`, `smart_198_raw` |

- **AFR** (taux de panne annualisé, formule Backblaze) = pannes ÷ (jours-disque ÷ 365) × 100.
- Les statistiques globales sont datées du dernier jour des données. Relancer le job sur les mêmes données écrase les points au lieu de les dupliquer.

---

## Tester sans cluster

```bash
pip install -r partie4-restitution/spark/requirements.txt
cd partie4-restitution
pytest tests/
python tools/generate_sample_smart.py --sortie data/sample_smart.csv
cd spark
spark-submit rul_label.py --entree ../data/sample_smart.csv --format csv --sortie ../out/smart_rul
spark-submit failure_stats.py --entree ../out/smart_rul --no-influx --min-jours-disque 500
spark-submit m2_rul.py --entree ../out/smart_rul --sortie-modele ../out/models/m2_rul \
    --sortie-predictions ../out/m2_predictions_test --no-influx
spark-submit seuil_alerte.py --predictions ../out/m2_predictions_test --sortie ../out/models/seuil_alerte --no-influx
spark-submit predire_rul.py --entree ../data/sample_smart.csv --format csv \
    --modele ../out/models/m2_rul --seuil ../out/models/seuil_alerte --no-influx
```

Le jeu de test est volontairement « facile » : les compteurs se dégradent tous de la même façon avant la panne, donc les scores obtenus dessus ne veulent rien dire. Seuls les résultats sur les vraies données Backblaze comptent.

Avec InfluxDB lancé en local, il suffit de remplacer `--no-influx` par `--influx-url http://localhost:8086 --influx-token maintenance-token-dev`, puis d'ouvrir Grafana.

---

## Dashboard (SCRUM-19)

Le dashboard *Maintenance prédictive* est la page d'accueil de Grafana (http://localhost:3000). Il se rafraîchit toutes les 10 s, sur la dernière heure par défaut. Les courbes de disques (relevés Backblaze rejoués, donc datés dans le passé) gardent leur propre période de 2 ans.

| Rangée | Panneaux | Alimentée par |
|---|---|---|
| Alertes e-mail (24 h) | alertes envoyées, délai médian et maximal (objectif < 60 s), alertes par modèle, dernières alertes avec leur explication | `alertes/alerteur.py` |
| Disques — vue d'ensemble | indicateurs, pannes par jour, AFR par modèle, SMART avant la panne, sains / en panne | `failure_stats.py` |
| Disques — prédiction de panne | disques en alerte, seuil, modèle M2 retenu, RUL prédite et explication par disque, probabilité M1 et causes SHAP, comparaison des 3 modèles, précision/rappel par seuil | `m2_streaming.py`, `m2_rul.py`, `seuil_alerte.py`, M1 (partie 2) |
| Réseau — anomalies | anomalies détectées, équipements les plus anormaux | M3 (partie 3) |
| Logs syslog — incidents | messages par famille, familles dans le temps | M4 (partie 1) |

Les panneaux M1, M3 et M4 restent vides tant que ces modèles n'écrivent pas dans InfluxDB au format de [`docs/format_influxdb.md`](../docs/format_influxdb.md). Ils peuvent réutiliser `spark/influx.py` pour ça.

Pour modifier le dashboard, il faut modifier `tools/build_dashboard.py`, puis lancer `python tools/build_dashboard.py`.

---

## Dépannage

| Problème | Solution |
|---|---|
| `network maintenance-predictive_default not found` | Le cluster de la partie 1 n'est pas lancé |
| Grafana : « No data » | Vérifier la plage de temps, puis que le job SCRUM-39 a bien écrit (`--line-protocol points.txt` pour voir les points) |
| `InfluxDB a refusé l'écriture (401)` | Le token passé au job n'est pas celui du `.env` |
| Changement du token après le premier lancement | InfluxDB garde l'ancien : `docker compose down -v` puis relancer |
| `ModuleNotFoundError: No module named 'numpy'` (M2) | Installer numpy sur `spark-master` (voir « Sprint 3 ») |
| Panneau « Disques en alerte » en erreur « no record found » | M2 n'a pas encore écrit de prédiction : lancer `scripts/entrainer_m2.sh` puis le rejeu (partie 2) |
| `M2 désactivé : modèle ou seuil introuvable` dans `docker logs streaming` | Le modèle n'est pas publié dans HDFS : lancer `scripts/entrainer_m2.sh` |
| Aucun e-mail dans Mailpit | `docker logs alerteur` : « Démarrage : N alertes déjà présentes » est normal ; un e-mail part à la prochaine nouvelle alerte |
| Gmail refuse la connexion (535) | Utiliser un mot de passe d'application (compte Google → Sécurité → validation en 2 étapes) |
