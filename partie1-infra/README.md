# Partie 1 — Infrastructure & DevOps

Cluster Big Data conteneurisé de la plateforme de maintenance prédictive : **Kafka**, **HDFS** et **Spark**, lancés avec une seule commande.

Responsable : Maroua Ettouri

---

## Architecture

| Service | Conteneur(s) | Image | Rôle |
|---|---|---|---|
| Kafka (KRaft) | `kafka` | `apache/kafka:3.7.0` | Transport des données en temps réel |
| Init Kafka | `kafka-init` | `apache/kafka:3.7.0` | Crée les topics au démarrage, puis s'arrête |
| HDFS NameNode | `namenode` | `bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8` | Gère l'arborescence et la position des blocs |
| HDFS DataNodes | `datanode1`, `datanode2` | `bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8` | Stockent les blocs (réplication 2) |
| Spark Master | `spark-master` | `apache/spark:3.5.1` | Distribue les traitements |
| Spark Workers | `spark-worker1`, `spark-worker2` | `apache/spark:3.5.1` | Exécutent les traitements (2 cœurs, 2 Go chacun) |

Les versions sont figées volontairement : tout le monde utilise exactement le même cluster.

---

## Prérequis

- Docker Desktop avec l'intégration WSL 2 activée (sous Windows)
- Docker Compose v2 (`docker compose version`)
- Environ 6 Go de RAM disponibles pour Docker

---

## Lancer le cluster

```bash
cd partie1-infra
docker compose up -d
docker compose ps
```

Résultat attendu : tous les conteneurs sont `Up`, et `kafka-init` est `Exited (0)` (normal, il a fini son travail).

Arrêter le cluster :

```bash
docker compose down          # arrête les conteneurs, garde les données HDFS
docker compose down -v       # arrête et SUPPRIME les données HDFS
```

---

## Ports et adresses

| Service | Depuis ta machine | Depuis un autre conteneur |
|---|---|---|
| Kafka | `localhost:9092` | `kafka:29092` |
| HDFS (interface web) | http://localhost:9870 | — |
| HDFS (accès fichiers) | `localhost:9000` | `hdfs://namenode:9000` |
| Spark (interface web) | http://localhost:8080 | — |
| Spark Master | `localhost:7077` | `spark://spark-master:7077` |

> Les scripts Python lancés sur ta machine utilisent `localhost:9092`.
> Les jobs Spark (dans le cluster) utilisent `kafka:29092`.

---

## Topics Kafka

Créés automatiquement au démarrage (3 partitions chacun) :

| Topic | Contenu |
|---|---|
| `servers-smart` | Relevés SMART des disques (Backblaze) |
| `network-metrics` | Métriques SNMP (GNS3) et simulateur |
| `network-syslog` | Logs syslog des routeurs |

Le format des messages est décrit dans [`docs/format_json.md`](../docs/format_json.md).

---

## Tester le cluster

### 1. Kafka : envoyer et recevoir un message

Terminal 1 (consommateur) :

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic network-metrics --from-beginning
```

Terminal 2 (producteur), puis coller un message JSON et appuyer sur Entrée :

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:29092 --topic network-metrics
```

Résultat attendu : le message apparaît dans le terminal 1.

### 2. HDFS : écrire et lire un fichier

```bash
docker exec -it namenode bash -c "echo 'test hdfs' > /tmp/test.txt && \
  hdfs dfs -mkdir -p /data/test && \
  hdfs dfs -put -f /tmp/test.txt /data/test/ && \
  hdfs dfs -ls /data/test && \
  hdfs dfs -cat /data/test/test.txt"
```

Résultat attendu : le fichier est listé avec une réplication de `2`, puis son contenu s'affiche.
Interface web : http://localhost:9870 → onglet **Datanodes** → 2 nœuds en service.

### 3. Spark : calcul distribué

```bash
docker exec -it spark-master /opt/spark/bin/run-example \
  --master spark://spark-master:7077 SparkPi 10
```

Résultat attendu : `Pi is roughly 3.14...`
Interface web : http://localhost:8080 → **Alive Workers: 2**.

### 4. Spark + HDFS : lire un fichier HDFS depuis Spark

```bash
docker exec -it spark-master /opt/spark/bin/spark-shell --master spark://spark-master:7077
```

Puis dans `scala>` :

```scala
spark.read.textFile("hdfs://namenode:9000/data/test/test.txt").show(false)
:quit
```

Résultat attendu : un tableau contenant le texte du fichier.

---

## Dépannage

| Problème | Solution |
|---|---|
| `docker: command not found` dans WSL | Docker Desktop → Settings → Resources → WSL integration → activer la distribution |
| `permission denied ... docker.sock` | `sudo usermod -aG docker $USER` puis `wsl --shutdown` et rouvrir le terminal |
| Un conteneur s'arrête avec `Exited (137)` | Manque de mémoire : augmenter la RAM allouée à Docker |
| Les DataNodes n'apparaissent pas sur :9870 | Attendre 1 minute, puis `docker logs datanode1` |

---

## Réalisé par sprint

| Sprint | Réalisé |
|---|---|
| S1 | Cluster Kafka, HDFS et Spark, format JSON commun, Jira et GitHub |
| S2 | Persistance Kafka, CI GitHub Actions (3 vérifications), collecteur syslog vers Kafka |
| S3 | Job Spark Streaming vers HDFS (SCRUM-47), modèle M4 (SCRUM-43 à 46) |
| S4 | M4 dans le streaming (SCRUM-59), plateforme en une commande, intégration de M1, M2 et M3 |

---

## Collecteur syslog

Le service `syslog-collector` reçoit les logs des routeurs (UDP 514), les convertit au format JSON commun et les publie dans le topic `network-syslog`.

| Variable | Rôle | Valeur par défaut |
|---|---|---|
| `KAFKA_BOOTSTRAP` | Adresse de Kafka | `kafka:29092` |
| `KAFKA_TOPIC` | Topic de destination | `network-syslog` |
| `ROUTEURS` | Correspondance IP → nom, ex. `192.168.10.1=R1,192.168.10.2=R2` | vide (l'IP est utilisée) |

Test sans routeur :

```bash
docker exec syslog-collector python -c "import socket; s=socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.sendto(b'<187>%LINK-3-UPDOWN: Interface FastEthernet0/1, changed state to down', ('127.0.0.1', 514))"
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic network-syslog --from-beginning --timeout-ms 30000
```

---

## Organisation en 3 nœuds

Le cluster suit une architecture **1 master + 2 workers**, comme prévu dans le cahier des charges :

~~~text
                    ┌──────────────────────────┐
                    │          MASTER          │
                    │  kafka · namenode        │
                    │  spark-master            │
                    └────────────┬─────────────┘
                 ┌───────────────┴───────────────┐
    ┌────────────┴────────────┐     ┌────────────┴────────────┐
    │        WORKER 1         │     │        WORKER 2         │
    │  datanode1              │     │  datanode2              │
    │  spark-worker1 (2c/2Go) │     │  spark-worker2 (2c/2Go) │
    └─────────────────────────┘     └─────────────────────────┘
~~~

- Le **master** coordonne : il reçoit les données (Kafka), sait où sont les blocs (NameNode) et distribue les calculs (Spark Master).
- Les **workers** stockent les blocs HDFS (réplication 2) et exécutent les tâches Spark en parallèle.
- **Scalabilité :** ajouter un worker revient à dupliquer un bloc `datanodeN` + `spark-workerN` dans le `docker-compose.yml`, sans modifier le code.

## Job Spark Streaming (SCRUM-47)

`streaming/pipeline_streaming.py` lit en continu les 3 topics Kafka, décode le format JSON commun et écrit les messages dans HDFS (Parquet, partitionné par `type` et par jour).

```bash
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  /opt/streaming/pipeline_streaming.py --sortie hdfs
```

| Option | Valeur par défaut | Rôle |
|---|---|---|
| `--sortie` | `console` | `console` pour tester, `hdfs` pour stocker |
| `--depart` | `latest` | `earliest` pour relire l'historique des topics |
| `--hdfs` | `/data/stream/messages` | dossier Parquet de sortie |
| `--checkpoint` | `/checkpoints/streaming` | position de reprise en cas de redémarrage |

Vérification : `docker exec namenode hdfs dfs -ls -R /data/stream/messages`
## Lancer la plateforme

Depuis la racine du dépôt, une seule commande démarre tout (cluster Kafka, HDFS, Spark, collecteur syslog, InfluxDB, Grafana, alertes e-mail et job Spark Streaming avec M1, M2, M3 et M4) :

```bash
cp .env.example .env   # facultatif : identifiants personnalisés (voir .env.example)
docker compose up -d
```

| Interface | Adresse |
|---|---|
| Grafana | http://localhost:3000 |
| E-mails d'alerte (Mailpit) | http://localhost:8025 |
| InfluxDB | http://localhost:8086 |
| Spark | http://localhost:8080 |
| HDFS | http://localhost:9870 |

Suivre le job : `docker logs -f streaming`. Tout arrêter sans perdre les données : `docker compose stop` (ou `docker compose down`). `docker compose down -v` supprime les données.
M2 s'active quand son modèle est publié dans HDFS : `./partie4-restitution/scripts/entrainer_m2.sh` (voir le README de la partie 4).
Rejouer des messages réels sans GNS3 : `python partie1-infra/rejeu/rejeu_reseau.py --donnees <dossier Parquet> --vitesse 5` (voir `--help`).

---

## Modèle M4 : classement des logs syslog (SCRUM-43 à 46, SCRUM-59)

M4 range chaque log syslog des routeurs dans une famille d'incident : interface / lien, voisinage OSPF, redémarrage, configuration, sécurité / connexion, ressources CPU / mémoire. Les logs réels n'ont pas d'étiquette : le modèle est **non supervisé**.

| Étape | Fichier | Rôle |
|---|---|---|
| Données simulées | `m4/generer_logs.py` | 600 logs Cisco simulés, 6 familles |
| Nettoyage | `m4/pretraitement.py` | retire gravité, IP, interfaces, utilisateurs, processus et chiffres |
| Comparaison | `m4/comparer_modeles.py` | K-Means, clustering hiérarchique et DBSCAN (silhouette, pureté, ARI) |
| Entraînement | `m4/entrainer_m4.py` | TF-IDF + K-Means, nom de chaque groupe = famille majoritaire |
| Logs réels | `m4/etiqueter_reels.py` | étiquette les logs GNS3 avec les scénarios de la partie 3, pour l'évaluation seulement |
| Évaluation | `m4/evaluer_reels.py`, `m4/test2_reels.py` | test 1 et test 2 sur les logs réels |
| Temps réel | `m4/exporter_m4.py`, `m4/classeur_m4.py`, `m4/modele_m4.json` | modèle exporté en JSON et appliqué en Python pur dans le job streaming (`--m4`) |

**Pourquoi K-Means** : les trois méthodes forment de bons groupes, mais seul K-Means sait classer un **nouveau** log (`predict`), ce qu'exige le temps réel.

**Résultats** (détail dans `m4/resultats/`) :

| Test | Données | Logs bien classés |
|---|---|---|
| Logs simulés (k = 10) | 600 logs simulés | 92,5 % |
| Test 1 | entraîné sur le simulé, testé sur 203 logs réels | 161/203 (79,3 %) |
| **Test 2 final (k = 15)** | entraîné sur 600 simulés + 83 réels (essai 1), testé sur 81 réels (essai 2) | **78/81 (96,3 %)** |

- **k = 15** est choisi sur l'essai 1 (96,4 % contre 78,3 % au mieux pour k ≤ 14), jamais sur l'essai 2, qui sert de test.
- Erreur restante : `Configured from memory` (un redémarrage) est classé en configuration, car M4 lit chaque message seul, sans contexte.

**Pourquoi un export JSON** : les conteneurs Spark n'ont pas scikit-learn (et utilisent Python 3.8). Le vocabulaire, les poids IDF et les 15 centres sont exportés dans `modele_m4.json`, puis `classeur_m4.py` les applique sans aucune bibliothèque. Les résultats vont dans InfluxDB (`incidents_syslog`).

Réentraîner (facultatif, sur une machine avec scikit-learn) :

```bash
cd partie1-infra/m4
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python generer_logs.py                       # 600 logs simulés
python etiqueter_reels.py --logs <Parquet>   # logs réels exportés de HDFS (données hors Git)
python test2_reels.py                        # choix de k sur l'essai 1, test sur l'essai 2
python exporter_m4.py                        # met à jour modele_m4.json
```
