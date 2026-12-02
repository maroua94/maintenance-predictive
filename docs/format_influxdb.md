# Format des résultats dans InfluxDB (dashboard Grafana)

> Version 1.0 — proposition de la partie 4 (SCRUM-55), à valider par l'équipe

Chaque modèle écrit ses résultats dans InfluxDB pour que le dashboard **Maintenance prédictive** les affiche.
Ce document fixe **où** et **sous quelle forme** écrire, comme `format_json.md` le fait pour Kafka.

---

## 1. Connexion

| Paramètre | Valeur (cluster) | Valeur (depuis ta machine) |
|---|---|---|
| URL | `http://influxdb:8086` | `http://localhost:8086` |
| Organisation | `ensa` | `ensa` |
| Bucket | `maintenance` | `maintenance` |
| Token | `maintenance-token-dev` (ou celui du `.env` de la partie 4) | idem |

InfluxDB et Grafana se lancent depuis `partie4-restitution/` (voir son README) et se branchent sur le réseau du cluster.

## 2. Comment écrire

Le plus simple est de réutiliser `partie4-restitution/spark/influx.py`. Il ne demande aucune installation : il n'utilise que la bibliothèque standard de Python.

```python
import sys
sys.path.append("/opt/spark/work-dir/partie4")        # dossier où influx.py a été copié
from influx import ligne, ecrire_influx, minuit

lignes = [ligne("anomalies_reseau", {"device_id": "R1", "source": "gns3", "modele": "isolation_forest"},
                {"score": 0.93, "anomalie": 1}, horodatage)]      # horodatage : datetime UTC
ecrire_influx(lignes, "http://influxdb:8086", "maintenance-token-dev", "ensa", "maintenance")
```

Dans un job Spark, il faut agréger ou filtrer avant `collect()`, puis écrire depuis le driver. Si le volume est trop gros, on peut utiliser `foreachPartition`.

## 3. Règles

1. **Tags** = ce qui sert à filtrer ou grouper (identifiant, modèle, famille…). Ce sont toujours des textes.
2. **Champs** = les valeurs numériques. Un champ garde **toujours le même type** : un entier reste un entier (`1i` en line protocol), un décimal reste un décimal.
3. **Horodatage** = l'instant de la mesure (`timestamp` du message Kafka), en UTC, à la seconde. Si on réécrit le même point, l'ancien est remplacé au lieu d'être dupliqué.
4. Les noms suivent les mêmes règles que `format_json.md` : `snake_case`, avec l'unité dans le nom.

## 4. Measurements attendus par le dashboard

### Partie 2 — M1 (probabilité de panne d'un disque)

| Measurement | Tags | Champs | Panneau |
|---|---|---|---|
| `predictions_panne` | `device_id`, `model` | `proba_panne_7j` (décimal 0–1), `alerte` (entier 0/1) | *Disques les plus à risque (M1)* |

Écrire un point par disque et par jour prédit. Le panneau n'affiche que le dernier jour.

### Partie 3 — M3 (anomalies réseau)

| Measurement | Tags | Champs | Panneau |
|---|---|---|---|
| `anomalies_reseau` | `device_id`, `source` (`gns3` / `simulateur`), `modele` | `score` (décimal, plus grand = plus anormal), `anomalie` (entier 0/1) | *Anomalies détectées*, *Équipements les plus souvent anormaux* |

Écrire un point par équipement et par mesure analysée.

### Partie 1 — M4 (familles d'incidents syslog)

| Measurement | Tags | Champs | Panneau |
|---|---|---|---|
| `incidents_syslog` | `device_id`, `famille` (nom donné en SCRUM-46) | `nb_messages` (entier) | *Messages par famille*, *Familles dans le temps* |

Écrire un point par routeur, par famille et par fenêtre de temps (par exemple 1 minute), avec le nombre de messages classés dans cette famille.

### Partie 4 — déjà écrits (pour information)

| Measurement | Écrit par | Contenu |
|---|---|---|
| `kpi`, `pannes_jour`, `afr_modele`, `smart_reference`, `smart_non_nul`, `smart_avant_panne` | `failure_stats.py` (SCRUM-39) | statistiques de pannes |
| `m2_comparaison`, `m2_retenu` | `m2_rul.py` (SCRUM-53) | erreurs des 3 modèles de RUL |
| `seuil_alerte`, `seuil_choisi` | `seuil_alerte.py` (SCRUM-54) | précision et rappel par seuil, seuil retenu |
| `alertes_jour`, `predictions_rul` | `predire_rul.py` | disques en alerte et RUL prédite par disque |

## 5. Vérifier ce qui a été écrit

Dans InfluxDB (http://localhost:8086) → **Data Explorer** → bucket `maintenance`. Choisis le measurement, puis **Submit**.

Une autre solution consiste à écrire d'abord dans un fichier, pour contrôler les lignes sans InfluxDB : les scripts de la partie 4 acceptent `--no-influx --line-protocol points.txt`.
