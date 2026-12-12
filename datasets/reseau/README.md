# Dataset réseau — M3

## Description

Ce dossier contient les données utilisées pour les expérimentations
du modèle M3 de détection des anomalies réseau.

## 1. Données nettoyées

Le dossier clean contient les données Parquet organisées par source
et par date.

- simulateur : données générées par le simulateur réseau.
- gns3 : données collectées sur les routeurs via SNMP.

## 2. Jeux de test

Le dossier tests contient cinq jeux de test JSONL :
- test_graine1.jsonl
- test_graine2.jsonl
- test_graine3.jsonl
- test_graine4.jsonl
- test_graine7.jsonl

Ces jeux sont utilisés pour les expérimentations complémentaires
d'évaluation du modèle M3.

## 3. Utilisation

Les données sont exploitées par les scripts de la partie 3 :
- comparer_modeles.py
- evaluer_m3.py
- donnees.py
- m3_routeurs.py

Le modèle principal de détection réseau est basé sur Isolation Forest.

## 4. Formats

- Parquet : données nettoyées.
- JSONL : messages de test générés par le simulateur.

Les données simulées et les données SNMP réelles sont conservées
dans des répertoires distincts.
