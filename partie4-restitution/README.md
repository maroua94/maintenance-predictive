# Partie 4 — Restitution & Dashboard (Hamza)

Calcul des étiquettes et des statistiques de pannes avec **Spark**, stockage dans **InfluxDB**, affichage dans **Grafana**.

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
        spark/predire_rul.py               → disques en alerte → InfluxDB
                                                   │      ▲ M1 (partie 2), M3 (partie 3), M4 (partie 1)
                                                   ▼      │ voir docs/format_influxdb.md
                                Grafana : dashboard « Maintenance prédictive » (SCRUM-19, SCRUM-55)
~~~

| Élément | Fichier | Ticket |
|---|---|---|
| InfluxDB 2.7.12 + Grafana 13.3.0 | `docker-compose.yml` | SCRUM-18 |
| Datasource et dossier de dashboards créés au démarrage | `grafana/provisioning/` | SCRUM-18 |
| Dashboard Grafana (4 rangées, 24 panneaux) | `grafana/dashboards/maintenance-predictive.json` | SCRUM-19, SCRUM-55 |
| Générateur du dashboard (à modifier plutôt que le JSON) | `tools/build_dashboard.py` | SCRUM-55 |
| Branchement sur le réseau du cluster | `docker-compose.cluster.yml` | SCRUM-38 |
| Étiquette RUL (jours restants avant la panne) | `spark/rul_label.py` | SCRUM-40 |
| Statistiques de pannes en Spark SQL → InfluxDB | `spark/failure_stats.py` | SCRUM-39 |
| M2 : comparaison de 3 modèles de RUL (Spark MLlib) | `spark/m2_rul.py`, `spark/features.py` | SCRUM-53 |
| Réglage du seuil d'alerte | `spark/seuil_alerte.py` | SCRUM-54 |
| Prédiction M2 + alertes → InfluxDB | `spark/predire_rul.py` | SCRUM-54, SCRUM-55 |
| Lecture et format commun, configuration Spark | `spark/commun.py` | — |
| Écriture InfluxDB, réutilisable par les autres parties | `spark/influx.py` | SCRUM-55 |
| Jeu de données de test au format Backblaze | `tools/generate_sample_smart.py` | — |
| Tests (RUL, format commun, InfluxDB, variables M2, seuil) | `tests/` | — |

Les versions sont figées, comme pour le cluster. On utilise InfluxDB 2 parce que, depuis mai 2026, l'étiquette `influxdb:latest` désigne InfluxDB 3, dont l'API est différente.

---

## Lancer InfluxDB et Grafana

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

Identifiants par défaut (à changer dans `.env`) :

| Service | Valeur |
|---|---|
| InfluxDB | utilisateur `admin`, org `ensa`, bucket `maintenance`, token `maintenance-token-dev` |
| Grafana | utilisateur `admin`, mot de passe `admin` |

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

Grafana → Dashboards → **Maintenance prédictive** → *Maintenance prédictive — Disques (SMART)*.

| Rangée | Panneaux | Alimentée par |
|---|---|---|
| Disques — vue d'ensemble | indicateurs, pannes par jour, AFR par modèle, SMART avant la panne, sains / en panne | `failure_stats.py` |
| Disques — prédiction de panne | disques en alerte, seuil, modèle M2 retenu, RUL prédite par disque, probabilité M1, comparaison des 3 modèles, précision/rappel par seuil | `m2_rul.py`, `seuil_alerte.py`, `predire_rul.py`, M1 (partie 2) |
| Réseau — anomalies | anomalies détectées, équipements les plus anormaux | M3 (partie 3) |
| Logs syslog — incidents | messages par famille, familles dans le temps | M4 (partie 1) |

Les panneaux M1, M3 et M4 restent vides tant que ces modèles n'écrivent pas dans InfluxDB au format de [`docs/format_influxdb.md`](../docs/format_influxdb.md). Ils peuvent réutiliser `spark/influx.py` pour ça.

Pour modifier le dashboard, il faut modifier `tools/build_dashboard.py`, puis lancer `python tools/build_dashboard.py`.

La plage de temps par défaut est de 2 ans. Il faut l'ajuster à la période des données Backblaze rejouées.

---

## Dépannage

| Problème | Solution |
|---|---|
| `network maintenance-predictive_default not found` | Le cluster de la partie 1 n'est pas lancé |
| Grafana : « No data » | Vérifier la plage de temps, puis que le job SCRUM-39 a bien écrit (`--line-protocol points.txt` pour voir les points) |
| `InfluxDB a refusé l'écriture (401)` | Le token passé au job n'est pas celui du `.env` |
| Changement du token après le premier lancement | InfluxDB garde l'ancien : `docker compose down -v` puis relancer |
| `ModuleNotFoundError: No module named 'numpy'` (M2) | Installer numpy sur `spark-master` (voir « Sprint 3 ») |
| Panneau « Disques en alerte » en erreur « no record found » | `predire_rul.py` n'a pas encore écrit de prédiction |
