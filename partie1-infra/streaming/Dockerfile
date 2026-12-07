# Image du job Spark Streaming : apache/spark + les bibliothèques Python des modèles.
# Construite automatiquement par « docker compose up -d » (service streaming, docker-compose.yml racine).
#   numpy : M2 (pyspark.ml, partie 4)
# Ajouter ici les bibliothèques des autres modèles branchés dans le streaming (M1, M3).
FROM apache/spark:3.5.1

USER root
RUN (command -v pip3 >/dev/null 2>&1 || (apt-get update \
        && apt-get install -y --no-install-recommends python3-pip \
        && rm -rf /var/lib/apt/lists/*)) \
    && pip3 install --no-cache-dir numpy==1.26.4
USER spark
