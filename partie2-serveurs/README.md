# Partie 2 — Serveurs & Big Data (Imane)

Données SMART des disques (Backblaze) : récupération, rejeu dans Kafka, stockage dans HDFS, nettoyage avec Spark, étiquette « panne dans 7 jours » et modèle M1, appliqué en temps réel avec une explication SHAP pour chaque alerte.

## Installation

    python3 -m venv .venv && source .venv/bin/activate
    pip install -r partie2-serveurs/requirements.txt

Le nettoyage en local (`spark-submit`) demande aussi Java 11 ou 17. Les données restent hors du dépôt, dans `~/data/backblaze`.

## Organisation

| Dossier | Contenu |
|---|---|
| `scripts/` | `download_backblaze.sh` : téléchargement des données Backblaze |
| `collecte/` | `rejeu_backblaze.py` (CSV → Kafka) et `kafka_vers_hdfs.py` (Kafka → HDFS) |
| `traitement/` | `nettoyage_smart.py` : nettoyage et étiquetage avec Spark |
| `notebooks/` | Exploration, comparaison des modèles, réglage de XGBoost, SHAP |
| `m1/` | Export du modèle en JSON, prédiction en Python pur, branchement dans le streaming |
| `resultats/` | Graphiques SHAP |

## Données

- Modèle de disque retenu : **ST12000NM0008** (Seagate, 12 To) — voir `notebooks/01_exploration_smart.ipynb`
- Attributs SMART : 5, 9, 187, 194, 197, 198 (valeurs `_raw`)
- Période d'entraînement : avril 2025 → mars 2026 (12 mois)

## Utilisation

Télécharger un mois (données rangées dans `~/data/backblaze`, hors du dépôt) :

    ./partie2-serveurs/scripts/download_backblaze.sh Q1 2026 01

Nettoyer et étiqueter, en local :

    spark-submit --driver-memory 6g partie2-serveurs/traitement/nettoyage_smart.py \
      --entree "$HOME/data/backblaze/data_Q*/20*.csv" --format csv \
      --sortie "$HOME/data/backblaze/clean"

Sur le cluster, les valeurs par défaut lisent `hdfs://namenode:9000/data/smart/raw` et écrivent dans `hdfs://namenode:9000/data/smart/clean`.

## Sortie (`/data/smart/clean`)

`device_id`, `date`, `model`, `label` (1 le jour de la panne), `label_7j` (1 de J-6 à J), `smart_*_raw`.

Règles de nettoyage : 10 colonnes gardées et typées, lignes sans disque ou sans date supprimées, doublons supprimés (un relevé par disque et par jour), valeurs hors plage remplacées par `null`, valeurs manquantes complétées par la dernière valeur connue du disque. Les 6 derniers jours observés des disques sans panne sont retirés (étiquette incertaine).

Résultat sur 12 mois : 6 716 215 lignes, 19 041 disques, 511 pannes, 3 049 lignes `label_7j = 1`.

## Notebooks

| Notebook | Contenu |
|---|---|
| `01_exploration_smart.ipynb` | Choix du modèle de disque et des attributs SMART (janvier 2026) |
| `02_m1_comparaison_modeles.ipynb` | Comparaison des 4 modèles et des ratios de rééquilibrage |
| `03_m1_reglage_xgboost.ipynb` | Recherche par grille, choix du seuil, résultat sur le test |
| `04_m1_explication_shap.ipynb` | Explications SHAP globales et par alerte |

## Modèle M1 — panne dans les 7 jours

**Variables (11)** : les 6 attributs SMART, la variation sur 7 relevés de 5, 187, 197 et 198 (`_var7`), la température moyenne sur 7 jours (`smart_194_moy7`).

**Découpage** : 80 % / 20 % par disque (aucun disque dans les deux jeux), stratifié sur les disques en panne. L'entraînement est rééquilibré à 1 positif pour 200 négatifs ; le test garde la proportion réelle (≈ 1 pour 2 270).

**Première version** : sur 6 mois avec un ratio de 1 pour 50, la précision n'était que d'environ 5 %. Le passage à 12 mois et à 1 pour 200 l'a triplée (14 à 18 %).

**Comparaison** (`notebooks/02_m1_comparaison_modeles.ipynb`, PR-AUC sur le test, seuil 0,5) :

| Modèle | PR-AUC | Disques en panne détectés |
|---|---|---|
| Régression logistique | 0,116 | 66/102 |
| Random Forest | 0,127 | 70/102 |
| XGBoost | 0,140 | 68/102 |
| MLP | 0,134 | 75/102 |

XGBoost est retenu : meilleure PR-AUC (0,146 avec le ratio 1 pour 200), rapide et compatible avec SHAP. Le MLP détecte plus de disques au seuil 0,5, mais sa PR-AUC, qui évalue tous les seuils, est plus faible et il ne permet pas d'explications SHAP exactes.

**Réglage et seuil** (`notebooks/03_m1_reglage_xgboost.ipynb`) : validation croisée à 4 plis par disque (`StratifiedGroupKFold`) sur l'entraînement uniquement.

- Recherche par grille (12 combinaisons) : `max_depth = 3`, `learning_rate = 0.05`, `n_estimators = 300` (PR-AUC 0,147 ± 0,028). Les réglages plus complexes donnent de moins bons résultats.
- Seuil : le plus haut qui anticipe au moins 2/3 des pannes en validation, soit **0,3** (0,4 n'en anticipe que 63,2 %).
- Piste écartée : exiger 2 jours d'alerte consécutifs. Au seuil 0,5, les fausses alertes ne passent que de 3,6 à 3,0 par jour, mais les pannes détectées tombent de 66 à 49 sur 102.

**Résultat sur le test** (mesuré une seule fois) : PR-AUC 0,133, **81/102 disques en panne détectés** (79 %), 6,9 fausses alertes par jour sur 3 809 disques, précision 0,112.

Le modèle est enregistré hors du dépôt dans `~/data/backblaze/modeles/m1_xgboost.joblib`, avec le seuil et la liste des variables :

```python
import joblib
m1 = joblib.load("m1_xgboost.joblib")
proba = m1["modele"].predict_proba(X[m1["variables"]])[:, 1]
alerte = proba >= m1["seuil"]
```

### Explication des alertes (SHAP)

`notebooks/04_m1_explication_shap.ipynb` : `shap.TreeExplainer` sur le modèle M1, appliqué au jeu de test.

- Les alertes sont surtout expliquées par la hausse des erreurs non corrigibles sur 7 jours (`smart_187_raw_var7`), puis par leur total (`smart_187_raw`) et par la hausse des secteurs en attente et réalloués. L'âge et la température pèsent peu.
- Cette hausse est la première cause de 2 215 des 2 812 alertes du test (79 %).
- `top_causes` : pour chaque alerte, les 3 variables à la plus forte contribution positive, avec un libellé lisible (ex. « hausse des erreurs non corrigibles (7 j) »).

Graphiques : `resultats/shap_global.png`, `resultats/shap_alertes.png`, `resultats/shap_exemple_alerte.png`.

## Rejeu dans Kafka (`collecte/rejeu_backblaze.py`)

Rejoue les CSV journaliers Backblaze dans le topic `servers-smart`, dans l'ordre des dates, au format JSON commun (`docs/format_json.md`). Clé du message : `device_id`, pour que les relevés d'un disque restent dans l'ordre. Par défaut, seul le modèle ST12000NM0008 est rejoué (`--modele ""` pour tous).

Pour la démo, on rejoue avril 2026, postérieur à la période d'entraînement :

    ./partie2-serveurs/scripts/download_backblaze.sh Q2 2026 04
    python partie2-serveurs/collecte/rejeu_backblaze.py \
      --fichiers "$HOME/data/backblaze/data_Q2_2026/2026-04-*.csv" \
      --kafka localhost:9092 --intervalle 10

`--intervalle 10` envoie un jour de relevés toutes les 10 secondes (un mois en 5 minutes). Pour tester sans Kafka : `--intervalle 0 --sortie /tmp/rejeu_test.jsonl`.

Vérification (3 jours rejoués) : 55 406 messages envoyés, 55 406 dans le topic (18 445 / 18 691 / 18 270 par partition).

## Kafka → HDFS (`collecte/kafka_vers_hdfs.py`)

Job Spark Structured Streaming : lit le topic `servers-smart`, remet chaque message dans les colonnes des CSV Backblaze (`serial_number`, `date`, `model`, `capacity_bytes`, `failure`, `smart_*_raw`) et l'écrit en Parquet dans `hdfs://namenode:9000/data/smart/raw`, partitionné par date. Les messages illisibles ou d'une autre source sont écartés.

Par défaut, le job traite les messages disponibles puis s'arrête (`availableNow`) ; le checkpoint (`/checkpoints/smart-raw`) évite d'écrire deux fois le même message. `--continu` le laisse tourner en permanence (écriture toutes les 30 s).

Chaîne complète sur le cluster (cluster démarré, avril 2026 rejoué dans Kafka) :

    docker cp partie2-serveurs/collecte/kafka_vers_hdfs.py spark-master:/tmp/
    docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 --conf spark.jars.ivy=/tmp/.ivy2 \
      /tmp/kafka_vers_hdfs.py

    docker cp partie2-serveurs/traitement/nettoyage_smart.py spark-master:/tmp/
    docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      /tmp/nettoyage_smart.py

Après un démarrage, attendre que HDFS sorte du safe mode (`docker exec namenode hdfs dfsadmin -safemode get`) avant de lancer Spark.

Résultat (avril 2026) : 553 055 messages dans Kafka → 553 055 lignes dans `/data/smart/raw` (30 jours, 18 520 disques) → 442 548 lignes dans `/data/smart/clean` (18 519 disques, 56 pannes, 264 lignes `label_7j = 1`).

## M1 en temps réel (`m1/`)

Les conteneurs Spark n'ont pas xgboost : le modèle est exporté en JSON et appliqué en Python pur.

- `m1/exporter_m1.py` : exporte `m1_xgboost.joblib` dans `m1/modele_m1.json` (300 arbres, seuil, variables, libellés) et vérifie le résultat contre xgboost (`--verifier ~/data/backblaze/clean`). Résultat : 192 662 lignes, écart maximal 2,7e-07 sur les probabilités et 1,7e-06 sur les valeurs SHAP.
- `m1/predicteur_m1.py` : prédiction et valeurs SHAP exactes (Shapley par arbre, comme TreeExplainer), calculées seulement pour les alertes.
- `m1/m1_streaming.py` : branché dans `partie1-infra/streaming/pipeline_streaming.py` avec `--m1`. Pour chaque lot de `servers-smart`, garde les 7 derniers relevés de chaque disque et calcule les 11 variables comme à l'entraînement.

Champs écrits dans InfluxDB (`predictions_panne`) : `proba_panne_7j`, `alerte`, `top_causes`, `explication` (« Causes principales : … ») et `detecte_a`.

L'historique est gardé en mémoire : après un redémarrage, les variations sur 7 jours valent 0 pendant les 7 premiers relevés de chaque disque.

Démo (machine de 16 Go : plateforme allégée) :

    docker compose up -d streaming spark-worker1 datanode1 datanode2 grafana mailpit alerteur
    python partie2-serveurs/collecte/rejeu_backblaze.py --kafka localhost:9092 --intervalle 10 \
      --fichiers "$HOME/data/backblaze/data_Q2_2026/2026-04-*.csv"

Résultat sur avril 2026 : un lot de 147 611 relevés traité avec 42 alertes, visibles dans Grafana (http://localhost:3000, panneau « Disques les plus à risque (M1) », période « Last 2 years »). Les alertes partent par e-mail (Mailpit, http://localhost:8025) avec leurs 3 causes : délai mesuré de 14 s en moyenne et de 29 s au maximum, sous la minute exigée.

## Limites

- M1 ne couvre que le ST12000NM0008 ; un autre modèle de disque demande un nouvel entraînement.
- Précision de 0,112 : environ 7 fausses alertes par jour pour 3 809 disques.
- L'historique de 7 jours est en mémoire et repart de zéro après un redémarrage du streaming.
- M1 n'est pas réentraîné automatiquement.
