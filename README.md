# Plateforme Big Data de maintenance prédictive des serveurs et équipements réseau

Projet du module **IA & Big Data**, ENSA Marrakech, filière RSSP, décembre 2026.
Encadrant : **Pr. Hamada El Kabtane**.

La plateforme surveille des **disques de serveurs** et des **routeurs**, et prévient **avant la panne**. Les données arrivent en continu dans Kafka, Spark Streaming applique **4 modèles d'IA** en temps réel, HDFS archive tout, InfluxDB garde les résultats, Grafana les affiche et une **alerte e-mail expliquée** part en moins d'une minute. Toute la plateforme se lance avec **une seule commande**.

---

## Livrables

| Livrable | Emplacement |
|---|---|
| Rapport | [`livrables/Rapport_maintenance_predictive.pdf`](livrables/Rapport_maintenance_predictive.pdf) |
| Présentation | [`livrables/Presentation_maintenance_predictive.pdf`](livrables/Presentation_maintenance_predictive.pdf) |
| Vidéo de démonstration | [https://drive.google.com/file/d/1xVbHT9z3vlmymwhDkM77ICtxBQdXnh_P/view?usp=sharing] |
| Code source | ce dépôt : https://github.com/maroua94/maintenance-predictive |

---

## Équipe et répartition

Chaque membre est responsable d'une partie Big Data **et** d'un modèle d'IA.

| Partie | Dossier | Responsable | Big Data / DevOps | Modèle d'IA |
|---|---|---|---|---|
| 1. Infrastructure & DevOps | [`partie1-infra/`](partie1-infra/) | Maroua Ettouri (Scrum Master) | Cluster Kafka, HDFS, Spark ; CI ; collecteur syslog ; job Spark Streaming ; plateforme en une commande | **M4** : classement des logs syslog (TF-IDF + K-Means) |
| 2. Serveurs | [`partie2-serveurs/`](partie2-serveurs/) | Imane El Moutanabbih | Backblaze → Kafka → HDFS, nettoyage Spark | **M1** : panne de disque dans 7 jours (XGBoost + SHAP) |
| 3. Réseau | [`partie3-reseau/`](partie3-reseau/) | Marwa Rsaim | Topologie GNS3, collecte SNMP et syslog, simulateur | **M3** : détection d'anomalies réseau (Isolation Forest) |
| 4. Restitution | [`partie4-restitution/`](partie4-restitution/) | Hamza El Ouskini | InfluxDB, Grafana, alertes e-mail, Spark SQL | **M2** : jours restants avant la panne (régression, Spark MLlib) |

Chaque partie a son propre README avec ses scripts, ses dépendances et ses commandes.

---

## Architecture

```text
 Disques : SMART (Backblaze)      Routeurs GNS3 : SNMP + syslog
              |                              |
              +--------------+---------------+
                             |
          KAFKA (3 topics : servers-smart, network-metrics, network-syslog)
                             |
              SPARK STRUCTURED STREAMING
              (M1, M2, M3, M4 en temps réel)
                 |                       |
       HDFS (archive Parquet)     INFLUXDB (résultats des modèles)
                                         |
                              GRAFANA  +  ALERTES E-MAIL (Mailpit)
```

| Composant | Rôle |
|---|---|
| Kafka 3.7.0 (KRaft) | transport des données en temps réel, 3 topics |
| HDFS (1 NameNode, 2 DataNodes) | archive Parquet, réplication 2 |
| Spark 3.5.1 (1 master, 2 workers) | traitement en continu et application des modèles |
| InfluxDB 2.7 | résultats des modèles (séries temporelles) |
| Grafana | tableau de bord |
| Alerteur + Mailpit | e-mails d'alerte expliqués (quoi, pourquoi, que faire) |

Le format commun des messages est décrit dans [`docs/format_json.md`](docs/format_json.md), celui des résultats dans [`docs/format_influxdb.md`](docs/format_influxdb.md).

---

## Lancer la plateforme

### Prérequis

- Docker et Docker Compose v2 (`docker compose version`)
- Environ 8 Go de RAM pour Docker
- Python 3.11 et un environnement virtuel, seulement pour les scripts lancés hors conteneurs (rejeu Backblaze, collecteur SNMP, notebooks)
- Pour la partie réseau en direct : GNS3 avec les routeurs R1, R2 et R3 (voir [`partie3-reseau/`](partie3-reseau/))

### Démarrage en une commande

```bash
git clone https://github.com/maroua94/maintenance-predictive.git
cd maintenance-predictive
cp .env.example .env        # facultatif : identifiants personnalisés
docker compose up -d
docker compose ps
```

La commande démarre 14 services : Kafka (et `kafka-init`, qui crée les topics puis s'arrête), HDFS, Spark, le collecteur syslog, InfluxDB, Grafana, Mailpit, l'alerteur et le job `streaming` avec les 4 modèles.

> Le fichier `.env` se place **à la racine**. Il est lu par tous les services, qui partagent ainsi le même jeton InfluxDB. Le `.env.example` de `partie4-restitution/` ne sert que pour lancer la partie 4 seule.
> Le jeton InfluxDB est fixé au **premier** démarrage. Pour le changer ensuite, il faut recréer le volume InfluxDB.

| Interface | Adresse |
|---|---|
| Grafana (tableau de bord) | http://localhost:3000 |
| Mailpit (e-mails d'alerte) | http://localhost:8025 |
| InfluxDB | http://localhost:8086 |
| Spark | http://localhost:8080 |
| HDFS | http://localhost:9870 |

### Alimenter la plateforme

| Source | Commande | Détails |
|---|---|---|
| Disques (M1, M2) | rejeu des fichiers Backblaze dans `servers-smart` | [`partie2-serveurs/`](partie2-serveurs/) |
| Routeurs SNMP (M3) | `python3 partie3-reseau/collecte/collecteur_snmp.py --kafka localhost:9092` | [`partie3-reseau/`](partie3-reseau/) |
| Routeurs syslog (M4) | automatique : les routeurs envoient en UDP 514 au collecteur | [`partie1-infra/`](partie1-infra/) |
| Sans GNS3 | `python partie1-infra/rejeu/rejeu_reseau.py --donnees <dossier Parquet> --vitesse 5` | rejoue des messages réels |

M2 s'active quand son modèle est publié dans HDFS : `./partie4-restitution/scripts/entrainer_m2.sh`.

### Suivre et arrêter

```bash
docker logs -f streaming     # le job Spark Streaming et les modèles
docker logs -f alerteur      # les alertes envoyées
docker compose stop          # arrête sans rien effacer
```

`docker compose down -v` supprime aussi les données (Kafka, HDFS, InfluxDB) : à éviter.

---

## Démonstration

1. Lancer la plateforme, GNS3 (R1, R2, R3) et le collecteur SNMP.
2. Générer du trafic normal entre les routeurs, attendre environ 5 minutes.
3. Couper une interface de R1 (`interface f1/0` puis `shutdown`).
4. M3 détecte l'anomalie, M4 classe les logs « interface / lien » et « voisinage OSPF ».
5. Les résultats apparaissent dans Grafana et l'e-mail d'alerte arrive dans Mailpit.
6. `no shutdown` : retour à la normale.

---

## Résultats

### M1 : panne de disque dans 7 jours (partie 2)

Données : Backblaze, avril 2025 à mars 2026, modèle de disque ST12000NM0008 : 6 716 215 relevés, 19 041 disques, 511 pannes. Quatre modèles comparés (régression logistique, Random Forest, XGBoost, MLP). **XGBoost** retenu pour sa PR-AUC et sa compatibilité avec SHAP.

Résultat sur le jeu de test, mesuré une seule fois, seuil 0,3 :

| Indicateur | Valeur |
|---|---|
| Disques en panne détectés | **81 / 102** (79 %) |
| Précision | **0,112** |
| Fausses alertes | **6,9 par jour** sur 3 809 disques |
| PR-AUC | 0,133 |

Le seuil bas privilégie la détection : rater une panne coûte plus cher qu'une fausse alerte. En contrepartie, environ 1 alerte sur 9 correspond à une vraie panne. Chaque alerte est expliquée par ses 3 causes SHAP principales.

En temps réel (avril 2026) : 147 611 relevés traités, 42 alertes, e-mail envoyé en 14 s en moyenne et 29 s au maximum.

### M2 : jours restants avant la panne (partie 4)

Trois modèles comparés dans Spark MLlib (régression linéaire, forêt aléatoire, gradient boosting), sur des disques jamais vus à l'entraînement. **Régression linéaire** retenue : MAE de **2,7 jours** près de la panne. Au seuil de 27 jours : 33 % des pannes détectées, 0,4 % de fausses alertes. M2 complète M1 sans le remplacer (R² négatif).

### M3 : anomalies réseau (partie 3)

Trois modèles non supervisés comparés. **Isolation Forest** retenu :

| Modèle | ROC AUC | Pannes détectées | Fausses alertes |
|---|---|---|---|
| **Isolation Forest** | **0,925** | **18 / 18** | **2 / 182** |
| One-Class SVM | 0,898 | 17 / 18 | 7 / 182 |
| LOF | 0,491 | 18 / 18 | 40 / 182 |

Après réglage (seuil et alerte après 5 relevés suspects consécutifs) : **112 / 112** pannes détectées sur six jeux de test, **1** fausse alerte sur 1 088 équipements normaux.

En direct : la coupure d'une interface de R1 est détectée immédiatement.

### M4 : classement des logs syslog (partie 1)

TF-IDF + **K-Means** (seul des trois modèles comparés capable de classer un nouveau log en temps réel).

| Test | Logs bien classés |
|---|---|
| Logs simulés (k = 10) | 92,5 % |
| Test 1 : entraîné sur le simulé, testé sur 203 logs réels | 79,3 % |
| **Test 2 : simulé + essai 1 réel, testé sur l'essai 2 (k = 15)** | **78 / 81 (96,3 %)** |

k = 15 est choisi sur l'essai 1, jamais sur l'essai 2.

### Chaîne Kafka → HDFS

Rejeu d'avril 2026 : 553 055 messages envoyés dans Kafka et 553 055 lignes dans HDFS, aucune perte. Après nettoyage : 442 548 lignes, 18 519 disques, 56 pannes.

---

## Organisation du dépôt

```text
maintenance-predictive/
├── README.md
├── docker-compose.yml          # plateforme complète en une commande
├── .env.example                # identifiants (copier en .env à la racine)
├── .github/workflows/ci.yml    # CI : docker-compose, flake8, démarrage de Kafka
├── docs/                       # formats communs (JSON, InfluxDB)
├── livrables/                  # rapport et présentation (PDF)
├── partie1-infra/              # Maroua : infrastructure, streaming, M4
│   ├── docker-compose.yml      # Kafka, HDFS, Spark, collecteur syslog
│   ├── streaming/              # job Spark Streaming (4 modèles)
│   ├── syslog/                 # collecteur syslog (UDP 514 -> Kafka)
│   ├── rejeu/                  # rejeu de messages réseau sans GNS3
│   └── m4/                     # M4 : TF-IDF + K-Means, résultats
├── partie2-serveurs/           # Imane : SMART, M1
│   ├── scripts/ collecte/ traitement/
│   ├── notebooks/              # exploration, comparaison, réglage, SHAP
│   ├── m1/                     # M1 en temps réel
│   └── resultats/              # graphiques SHAP
├── partie3-reseau/             # Marwa : GNS3, SNMP, M3
│   ├── gns3/                   # configurations R1, R2, R3, topologie, scénarios
│   ├── collecte/ simulateur/ traitement/
│   └── detection/              # M3 : Isolation Forest
└── partie4-restitution/        # Hamza : InfluxDB, Grafana, alertes, M2
    ├── grafana/ alertes/
    ├── spark/                  # M2 (RUL) et seuil d'alerte
    └── tests/
```

Les données (Backblaze, Parquet, CSV) ne sont pas dans Git : elles sont téléchargées ou produites par les scripts. Seuls les modèles exportés en JSON, nécessaires au job streaming, sont versionnés.

---

## Gestion du projet

- **Scrum** : 4 sprints d'une semaine, suivis dans Jira (une epic par partie), Scrum Master : Maroua Ettouri.
- **Git** : une branche par partie, fusion dans `main` uniquement par pull request relue.
- **CI GitHub Actions** à chaque pull request : validité des `docker-compose`, erreurs Python bloquantes (flake8), démarrage de Kafka et création des 3 topics.

---

## Limites et perspectives

| Limite | Piste |
|---|---|
| M1 ne couvre qu'un modèle de disque, avec une précision de 0,112 | étendre à d'autres disques, enrichir les données de pannes |
| M2 reste peu précis loin de la panne | variables supplémentaires, autres modèles |
| M4 lit chaque log seul, sans contexte | tenir compte des messages voisins |
| Réseau testé sur GNS3 et un simulateur | valider sur une infrastructure réelle |
| Pas de réentraînement automatique | réentraîner depuis l'archive HDFS |
| Délai des alertes disques jusqu'à 2 min en rejeu accéléré, faute de ressources sur la VM | donner plus de ressources au cluster |
| Historique du streaming M1 gardé en mémoire | le persister pour survivre à un redémarrage |
| Pas d'authentification ni de chiffrement sur Kafka | sécuriser Kafka et Grafana, déployer sur un vrai cluster |
