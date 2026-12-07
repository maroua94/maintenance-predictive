#!/usr/bin/env bash
# SCRUM-67 — Entraîner M2 et le publier dans HDFS pour le job Spark Streaming.
#
# Entraîne sur les données nettoyées de la partie 2 (12 mois, en local), règle le seuil,
# écrit la comparaison dans InfluxDB puis copie le modèle et le seuil dans HDFS (/models)
# et redémarre le conteneur streaming, qui active M2 au démarrage.
#
# Prérequis : plateforme lancée (docker compose up -d), pyspark 3.5.1 + numpy en local
#   (pip install -r partie4-restitution/spark/requirements.txt).
#
# Usage, depuis la racine du dépôt :
#   ./partie4-restitution/scripts/entrainer_m2.sh                       # ~/data/backblaze/clean
#   ./partie4-restitution/scripts/entrainer_m2.sh /chemin/vers/clean    # autre dossier Parquet
#   MEMOIRE=4g ./partie4-restitution/scripts/entrainer_m2.sh            # moins de mémoire pour Spark
set -euo pipefail

CLEAN="${1:-$HOME/data/backblaze/clean}"
TRAVAIL="${TRAVAIL:-$HOME/data/backblaze/m2}"
TOKEN="${INFLUXDB_TOKEN:-maintenance-token-dev}"
INFLUX="--influx-url http://localhost:8086 --influx-token $TOKEN"
SPARK="spark-submit --driver-memory ${MEMOIRE:-6g}"

if [ ! -d "$CLEAN" ]; then
  echo "Données nettoyées introuvables : $CLEAN (sortie de partie2-serveurs/traitement/nettoyage_smart.py)" >&2
  exit 1
fi
mkdir -p "$TRAVAIL/modeles"
cd "$(dirname "$0")/../spark"

echo "== 1/4 Étiquette RUL (SCRUM-40)"
$SPARK rul_label.py --entree "$CLEAN" --sortie "$TRAVAIL/rul"

echo "== 2/4 Comparaison des 3 modèles M2 (SCRUM-53)"
$SPARK m2_rul.py --entree "$TRAVAIL/rul" --sortie-modele "$TRAVAIL/modeles/m2_rul" \
  --sortie-predictions "$TRAVAIL/m2_predictions_test" $INFLUX

echo "== 3/4 Seuil d'alerte (SCRUM-54)"
$SPARK seuil_alerte.py --predictions "$TRAVAIL/m2_predictions_test" \
  --sortie "$TRAVAIL/modeles/seuil_alerte" $INFLUX

echo "== 4/4 Publication dans HDFS et redémarrage du streaming"
docker exec namenode rm -rf /tmp/m2
docker exec namenode mkdir -p /tmp/m2
for dossier in m2_rul m2_rul_meta seuil_alerte; do
  docker cp "$TRAVAIL/modeles/$dossier" namenode:/tmp/m2/
done
docker exec namenode hdfs dfs -mkdir -p /models
docker exec namenode hdfs dfs -rm -r -f /models/m2_rul /models/m2_rul_meta /models/seuil_alerte
docker exec namenode hdfs dfs -put /tmp/m2/m2_rul /tmp/m2/m2_rul_meta /tmp/m2/seuil_alerte /models/
docker restart streaming

echo "M2 publié. Vérifier : docker logs -f streaming   (ligne « M2 actif : alerte si RUL prédite <= ... »)"
