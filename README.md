
# Plateforme Big Data de Maintenance Prédictive des Serveurs et Équipements Réseau

## 1. Présentation du projet

Ce projet consiste à concevoir et à développer une plateforme Big Data dédiée à la maintenance prédictive des serveurs et des équipements réseau.

Dans une infrastructure informatique, une panne matérielle ou un dysfonctionnement réseau peut provoquer une interruption de service, une perte de données et des coûts importants de maintenance.

Les approches traditionnelles reposent principalement sur la maintenance corrective, réalisée après l'apparition d'une panne, ou sur la maintenance préventive, organisée à intervalles réguliers.

La maintenance prédictive propose une approche différente : exploiter les données historiques et les données de supervision afin d'identifier les signes précurseurs d'une défaillance, de détecter les comportements anormaux et d'aider les administrateurs à intervenir avant qu'une panne ne survienne.

L'objectif de ce projet est donc de mettre en place une chaîne complète de collecte, de transport, de stockage, de traitement et d'analyse des données, intégrant plusieurs modèles de Machine Learning et un système de visualisation et d'alerting.

## 2. Objectifs du projet

Les principaux objectifs sont :

- Collecter les données provenant des serveurs et des équipements réseau.
- Exploiter les données SMART des disques durs afin d'anticiper les pannes matérielles.
- Mettre en place une architecture Big Data permettant de traiter des volumes importants de données.
- Détecter les anomalies dans le comportement des équipements réseau.
- Analyser et regrouper les messages Syslog afin de faciliter l'identification des incidents.
- Estimer le temps restant avant une panne de disque.
- Centraliser les résultats des modèles dans une base de données adaptée aux séries temporelles.
- Présenter les résultats dans des tableaux de bord Grafana.
- Déclencher des alertes afin d'informer les administrateurs des situations à risque.

## 3. Architecture globale

La plateforme repose sur une architecture distribuée organisée autour de plusieurs composants complémentaires.

### 3.1 Chaîne de traitement des données

Le fonctionnement global suit les étapes suivantes :

1. **Collecte des données :** récupération des données SMART des disques, des métriques réseau et des messages Syslog.
2. **Transport des données :** Kafka assure la transmission des événements dans les différents flux.
3. **Traitement Big Data :** Spark Structured Streaming permet de lire, transformer et traiter les données.
4. **Stockage distribué :** HDFS conserve les données historiques sous forme de fichiers Parquet.
5. **Analyse intelligente :** les modèles de Machine Learning réalisent la prédiction des pannes, l'estimation du temps restant et la détection des anomalies.
6. **Stockage des résultats :** InfluxDB centralise les résultats nécessaires à la supervision.
7. **Visualisation :** Grafana présente les indicateurs, les prédictions et les alertes.
8. **Notification :** un système d'alerting transmet les alertes par e-mail.

### 3.2 Schéma logique de l'architecture

```text
          SOURCES DE DONNÉES
                   |
       +-----------+-----------+
       |           |           |
   Données       Données     Messages
    SMART        Réseau       Syslog
       |           |           |
       +-----------+-----------+
                   |
                 KAFKA
                   |
        SPARK STRUCTURED STREAMING
                   |
          +--------+--------+
          |                 |
         HDFS          TRAITEMENTS
      (Parquet)        ET ANALYSES
                            |
                 +----------+----------+
                 |          |          |
                M1         M2         M3 / M4
                 |          |          |
                 +----------+----------+
                            |
                         INFLUXDB
                            |
                         GRAFANA
                            |
                     SYSTÈME D'ALERTES
                            |
                         E-MAIL
```

Ce schéma représente le flux logique général de la plateforme. Les traitements et les modèles sont organisés selon les différentes parties du projet.

## 4. Organisation du projet

Le projet est divisé en quatre parties complémentaires.

### Partie 1 — Infrastructure Big Data

Dossier : `partie1-infra/`

Cette partie concerne la mise en place de l'environnement Big Data et des composants nécessaires au fonctionnement de la plateforme.

Principales responsabilités :

- Préparation de l'environnement d'exécution.
- Mise en place de l'architecture distribuée.
- Configuration des services Kafka, Spark et HDFS.
- Gestion des flux de données.
- Intégration des composants nécessaires au fonctionnement global.
- Mise en place de la chaîne de streaming.

Technologies principales :

- Docker et Docker Compose
- Apache Kafka
- Apache Spark
- HDFS
- Python

### Partie 2 — Serveurs et prédiction des pannes

Dossier : `partie2-serveurs/`

Cette partie est consacrée à l'analyse des données SMART des disques durs et à la prédiction des pannes matérielles.

La source principale des données est le jeu de données Backblaze, qui contient des informations sur l'état des disques et leurs attributs SMART.

Les principales étapes sont :

- Téléchargement des données Backblaze.
- Rejeu des données dans Kafka.
- Stockage des données dans HDFS.
- Nettoyage et préparation des données avec Spark.
- Création de l'étiquette `label_7j`, qui indique si une panne est susceptible de survenir dans les sept jours.
- Exploration des attributs SMART.
- Entraînement et comparaison de plusieurs modèles de Machine Learning.
- Explication des prédictions avec SHAP.
- Intégration du modèle M1 dans le traitement en streaming.

#### Modèle M1 — Prédiction des pannes

M1 prédit si un disque risque de tomber en panne dans les sept prochains jours.

Quatre modèles ont été comparés :

- Régression logistique
- Random Forest
- XGBoost
- MLP

XGBoost a été retenu sur la base de la PR-AUC et de sa compatibilité avec les explications SHAP.

Résultat obtenu sur le jeu de test :

- 81 disques détectés parmi 102 disques en panne.
- Taux de détection : environ 79 %.
- PR-AUC : 0,133.
- Seuil de décision : 0,3.

SHAP permet d'identifier les principales variables ayant contribué à chaque alerte, notamment l'évolution des erreurs non corrigibles et les secteurs réalloués ou en attente.

#### Modèle M2 — Estimation du temps restant avant panne

M2 vise à estimer le nombre de jours restants avant la défaillance d'un disque.

Plusieurs approches de régression ont été étudiées :

- Régression linéaire
- Random Forest
- Gradient Boosting

La régression linéaire a été retenue avec une MAE de 2,7 jours, selon l'évaluation réalisée dans le projet.

### Partie 3 — Supervision et détection des anomalies réseau

Dossier : `partie3-reseau/`

Cette partie concerne la surveillance du comportement des équipements réseau et l'identification des situations anormales.

Les données réseau sont exploitées à partir de l'environnement de simulation et des mécanismes de supervision.

Les principales activités comprennent :

- Mise en place d'une topologie réseau avec GNS3.
- Collecte des métriques réseau.
- Exploitation des données SNMP.
- Collecte et analyse des messages Syslog.
- Préparation des données destinées aux modèles.
- Détection des comportements inhabituels.
- Identification des familles d'incidents.

Deux modèles sont utilisés :

#### Modèle M3 — Détection des anomalies réseau

M3 utilise l'algorithme Isolation Forest afin d'identifier les comportements inhabituels dans les données réseau.

Il permet de repérer des observations qui s'écartent du fonctionnement habituel du réseau.

#### Modèle M4 — Classification des messages Syslog

M4 exploite les messages Syslog afin de regrouper les événements similaires.

La méthode utilisée repose sur :

- TF-IDF pour la représentation numérique des messages.
- K-Means pour le regroupement des messages en familles d'incidents.

L'objectif est de faciliter l'analyse des journaux et l'identification des événements récurrents.

### Partie 4 — Restitution, visualisation et alerting

Dossier : `partie4-restitution/`

Cette partie concerne la présentation des résultats et leur exploitation par les administrateurs.

Les résultats produits par les différents traitements et modèles sont centralisés afin de permettre leur visualisation.

Les principales fonctionnalités sont :

- Présentation des résultats des modèles.
- Visualisation des risques de panne.
- Affichage des alertes liées aux disques.
- Présentation des indicateurs de supervision réseau.
- Exploitation des résultats de détection des anomalies.
- Affichage des informations utiles à l'analyse des incidents.
- Envoi de notifications par e-mail.

Technologies principales :

- InfluxDB
- Grafana
- Mailpit

Grafana permet de consulter les indicateurs et les résultats de la maintenance prédictive.

Mailpit permet de visualiser et de vérifier les notifications e-mail générées par la plateforme pendant les démonstrations.

## 5. Technologies utilisées

| Technologie | Rôle dans le projet |
|---|---|
| Python | Développement des scripts et des traitements |
| Apache Kafka | Transport des flux de données |
| Apache Spark | Traitement et transformation des données |
| HDFS | Stockage distribué des données historiques |
| Parquet | Format de stockage des données traitées |
| Docker | Conteneurisation des services |
| Docker Compose | Orchestration des conteneurs |
| GNS3 | Simulation de l'infrastructure réseau |
| SNMP | Collecte des informations de supervision réseau |
| Syslog | Collecte des journaux système et réseau |
| Scikit-learn | Modèles de Machine Learning |
| XGBoost | Prédiction des pannes de disques |
| SHAP | Explication des prédictions |
| InfluxDB | Stockage des résultats temporels |
| Grafana | Visualisation et supervision |
| Mailpit | Vérification des notifications e-mail |
| Git et GitHub | Gestion du code source et collaboration |
| GitHub Actions | Automatisation des workflows CI/CD |
| Jira | Organisation du travail en équipe avec Scrum |

## 6. Organisation du dépôt

```text
maintenance-predictive/
│
├── partie1-infra/
│   └── Infrastructure Big Data,
│       configuration et streaming
│
├── partie2-serveurs/
│   ├── scripts/
│   ├── collecte/
│   ├── traitement/
│   ├── notebooks/
│   ├── m1/
│   ├── resultats/
│   └── README.md
│
├── partie3-reseau/
│   └── Simulation réseau,
│       collecte et modèles M3/M4
│
├── partie4-restitution/
│   └── Visualisation,
│       tableaux de bord et alerting
│
├── docs/
│   └── Documentation et formats communs
│
├── docker-compose.yml
│
└── README.md
```

Cette arborescence présente l'organisation générale attendue du dépôt. Chaque partie possède son propre README détaillant ses scripts, ses dépendances et son utilisation.

## 7. Installation et prérequis

### 7.1 Prérequis

Avant de démarrer la plateforme, les outils suivants sont nécessaires :

- Linux ou environnement compatible.
- Docker.
- Docker Compose.
- Python 3.
- Java 11 ou 17 pour les traitements Spark concernés.
- Git.
- Ressources suffisantes pour exécuter les différents conteneurs.

La configuration exacte dépend des ressources disponibles sur la machine.

### 7.2 Récupération du projet

```bash
git clone <URL_DU_DEPOT>
cd maintenance-predictive
```

### 7.3 Installation de l'environnement Python

Pour la partie Python, il est recommandé de créer un environnement virtuel :

```bash
python3 -m venv .venv
source .venv/bin/activate
```

Les dépendances sont à installer selon les fichiers `requirements.txt` présents dans les différentes parties.

Exemple pour la partie serveurs :

```bash
pip install -r partie2-serveurs/requirements.txt
```

### 7.4 Démarrage de l'infrastructure

Depuis la racine du projet, si le fichier Docker Compose est configuré :

```bash
docker compose up -d
```

Vérifier ensuite l'état des conteneurs :

```bash
docker compose ps
```

Pour consulter les journaux :

```bash
docker compose logs -f
```

La disponibilité des services dépend de leur configuration et de l'ordre de démarrage nécessaire à chaque composant.

## 8. Fonctionnement général de la plateforme

Le fonctionnement global peut être résumé en plusieurs phases.

### Phase 1 — Collecte

Les données sont récupérées depuis les différentes sources :

- Backblaze pour les données SMART.
- GNS3 et les mécanismes de supervision pour les données réseau.
- Syslog pour les journaux d'événements.

### Phase 2 — Transport et stockage

Kafka assure le transport des événements.

Spark consomme les flux et effectue les traitements nécessaires.

Les données historiques sont conservées dans HDFS, notamment sous forme de fichiers Parquet.

### Phase 3 — Analyse et prédiction

Les modèles réalisent leurs tâches respectives :

- M1 : prédiction des pannes de disques dans les sept jours.
- M2 : estimation du temps restant avant une panne de disque.
- M3 : détection des anomalies réseau.
- M4 : regroupement des messages Syslog en familles d'incidents.

### Phase 4 — Restitution

Les résultats sont envoyés vers InfluxDB.

Grafana permet de consulter les tableaux de bord et les indicateurs.

Le système d'alerting peut générer des notifications e-mail lorsqu'une situation nécessite une intervention.

## 9. Résultats obtenus

Les résultats suivants concernent les expérimentations documentées dans les différentes parties du projet.

### 9.1 Résultats de la partie serveurs

Sur la période d'entraînement d'avril 2025 à mars 2026 :

- 6 716 215 relevés SMART.
- 19 041 disques.
- 511 pannes.
- 3 049 lignes avec `label_7j = 1`.

Sur le jeu de test de M1 :

- 81 pannes détectées sur 102.
- PR-AUC de 0,133.
- Précision de 0,112.

### 9.2 Résultats de la chaîne Kafka et HDFS

Lors du rejeu des données d'avril 2026 :

- 553 055 messages envoyés dans Kafka.
- 553 055 lignes stockées dans HDFS.
- 442 548 lignes après nettoyage.
- 18 519 disques conservés.
- 56 pannes identifiées.

### 9.3 Résultats de l'intégration M1

Pendant la démonstration d'avril 2026 :

- 147 611 relevés traités.
- 42 alertes générées.
- Délai moyen d'envoi des e-mails : 14 secondes.
- Délai maximal mesuré : 29 secondes.

Les alertes sont consultables dans Grafana et les e-mails de démonstration dans Mailpit.

## 10. Limites du projet

Malgré les résultats obtenus, certaines limites ont été identifiées :

- Le modèle M1 est actuellement limité au modèle de disque ST12000NM0008.
- La précision de M1 reste limitée, avec un nombre de fausses alertes à prendre en compte.
- L'historique des sept derniers relevés utilisé par le streaming M1 est conservé en mémoire et est réinitialisé après un redémarrage.
- Le réentraînement automatique des modèles n'est pas encore intégré.
- La partie réseau repose sur un environnement de simulation ; les résultats doivent être confirmés sur une infrastructure réelle.
- L'estimation du temps restant avant panne par M2 reste moins précise à l'approche de la panne.

## 11. Perspectives d'amélioration

Plusieurs améliorations peuvent être envisagées :

- Étendre M1 à plusieurs modèles de disques.
- Enrichir les données d'entraînement avec davantage de pannes réelles.
- Améliorer la précision des modèles et réduire les fausses alertes.
- Mettre en place un mécanisme de réentraînement automatique.
- Persister l'historique des relevés afin de le conserver après un redémarrage.
- Tester la détection réseau sur une infrastructure réelle.
- Améliorer les tableaux de bord et les indicateurs de supervision.
- Déployer la plateforme sur un cluster disposant de ressources plus importantes.

## 12. Gestion du projet et collaboration

Le développement a été organisé en équipe selon une approche Scrum.

Les tâches ont été réparties en plusieurs parties afin de permettre le développement parallèle des différents composants.

Les outils de collaboration utilisés comprennent :

- Git et GitHub pour la gestion du code source.
- Les branches Git pour isoler les développements.
- Les Pull Requests pour intégrer les modifications.
- Jira pour organiser les tâches et les sprints.
- GitHub Actions pour l'automatisation de certains workflows.

Chaque membre est responsable d'une partie du projet, tout en assurant l'intégration de son travail dans l'architecture globale.

## 13. Conclusion

Ce projet met en œuvre une plateforme Big Data de maintenance prédictive destinée à améliorer la supervision des serveurs et des équipements réseau.

En combinant les technologies de collecte et de traitement des données avec des modèles de Machine Learning, la plateforme permet d'exploiter les données SMART, de détecter les anomalies réseau, de regrouper les événements Syslog et d'estimer le temps restant avant certaines défaillances.

L'intégration de Kafka, Spark, HDFS, InfluxDB et Grafana permet de construire une chaîne de traitement allant de la collecte des données jusqu'à leur restitution.

Ce travail constitue une base pour une solution de maintenance prédictive évolutive, qui pourra être enrichie par davantage de données, de nouveaux modèles et une intégration sur une infrastructure réelle.

---

**Projet académique — Maintenance prédictive des serveurs et équipements réseau**

