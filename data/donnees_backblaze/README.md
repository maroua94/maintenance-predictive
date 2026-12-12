# Backblaze Dataset – Predictive Maintenance

## 1. Présentation

Ce répertoire regroupe les données issues de Backblaze Drive Stats
utilisées dans le volet de maintenance prédictive des disques durs.

Ces données sont exploitées dans deux approches complémentaires :

- M1 : prédiction du risque de panne dans les 7 prochains jours.
- M2 : estimation de la durée de vie restante (RUL – Remaining Useful Life).

Les données sont organisées par modèle afin de faciliter leur
consultation et la reproduction des expériences.

## 2. Organisation des données

### M1 – Prédiction de panne

Répertoire : `M1_prediction_panne/`

Le sous-répertoire `demo_avril_st12/` contient les fichiers CSV
quotidiens du 1er au 10 avril 2026.

Ces fichiers correspondent aux données de démonstration utilisées
pour le rejeu des observations SMART et la vérification du
fonctionnement du pipeline M1.

Ils permettent notamment de reproduire le scénario de démonstration
à partir des données quotidiennes.

**Attention :** ce jeu de démonstration ne correspond pas au jeu
d'entraînement historique ni nécessairement au jeu de test utilisé
pour calculer les métriques finales de M1.

### M2 – Estimation de la durée de vie restante

Répertoire : `M2_estimation_RUL/`

Il contient trois sous-répertoires :

- `rul/` : données préparées pour le traitement de la durée de vie
  restante.
- `predictions_test/` : résultats des prédictions effectuées sur
  le jeu de test M2.
- `modeles/` : métadonnées et paramètres associés au modèle M2.

Les données RUL doivent être interprétées conformément à leur
préparation et à la séparation entraînement/test définies dans
les scripts du projet.

## 3. Utilisation des données

Les fichiers CSV de M1 peuvent être utilisés comme entrée du
processus de rejeu Backblaze.

Les données M2 permettent de consulter les données préparées
pour le calcul de la durée de vie restante ainsi que les résultats
de prédiction disponibles.

Les scripts de traitement, de prédiction et de rejeu sont à
consulter dans le répertoire `partie2-serveurs/`.

## 4. Données d'entraînement et d'évaluation

Les données de démonstration M1 ne doivent pas être confondues
avec les données historiques utilisées pour entraîner XGBoost.

Les jeux complets d'entraînement et de test M1 ne sont pas
encore identifiés dans ce répertoire.

Pour M2, les prédictions de test sont fournies, mais leur présence
ne signifie pas que les observations originales de test et le jeu
d'entraînement sont tous deux disponibles ici.

Cette distinction est conservée afin de garantir la traçabilité
des expériences et d'éviter toute confusion sur les résultats.

## 5. Source

Source des données : Backblaze Drive Stats.

https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data

Les données sont destinées à un usage pédagogique et expérimental
dans le cadre du projet de maintenance prédictive.
