# Format des résultats dans InfluxDB (dashboard Grafana)

> Version 1.1 — ajout de `explication` et `detecte_a` pour les alertes e-mail (SCRUM-66)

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

InfluxDB, Grafana et les alertes e-mail démarrent avec toute la plateforme (`docker compose up -d` à la racine).

## 2. Comment écrire

Le plus simple est de réutiliser `partie4-restitution/spark/influx.py`. Il ne demande aucune installation : il n'utilise que la bibliothèque standard de Python.

```python
import sys
import time
sys.path.append("/opt/partie4")    # partie4-restitution/spark, monté dans le conteneur streaming
from influx import ligne, ecrire_influx, minuit

lignes = [ligne("anomalies_reseau", {"device_id": "R1", "source": "gns3", "modele": "isolation_forest"},
                {"score": 0.93, "anomalie": 1, "detecte_a": int(time.time()),
                 "explication": "trafic entrant à +250 % de sa normale récente"}, horodatage)]  # datetime UTC
ecrire_influx(lignes, "http://influxdb:8086", "maintenance-token-dev", "ensa", "maintenance")
```

Dans un job Spark, il faut agréger ou filtrer avant `collect()`, puis écrire depuis le driver. Si le volume est trop gros, on peut utiliser `foreachPartition`.

## 3. Règles

1. **Tags** = ce qui sert à filtrer ou grouper (identifiant, modèle, famille…). Ce sont toujours des textes.
2. **Champs** = les valeurs (nombres, ou texte pour `explication`). Un champ garde **toujours le même type** : un entier reste un entier (`1i` en line protocol), un décimal reste un décimal, un texte reste un texte.
3. **Horodatage** = l'instant de la mesure (`timestamp` du message Kafka), en UTC, à la seconde. Si on réécrit le même point, l'ancien est remplacé au lieu d'être dupliqué.
4. Les noms suivent les mêmes règles que `format_json.md` : `snake_case`, avec l'unité dans le nom.

### Champs communs aux alertes (M1, M2, M3, M4)

Le service d'alertes e-mail (SCRUM-66) lit ces deux champs. Ils sont facultatifs, mais sans eux l'e-mail est moins précis.

| Champ | Type | Rôle |
|---|---|---|
| `explication` | texte | **Pourquoi** l'alerte, en une phrase lisible. Pour M1, ce sont les causes SHAP (`top_causes`), ex. « hausse des erreurs non corrigibles (7 j) ; secteurs en attente ». À écrire seulement quand `alerte = 1`. |
| `detecte_a` | entier | Heure du calcul par le pipeline, en secondes Unix (`int(time.time())`). Sert à mesurer le délai entre la détection et l'e-mail, qui doit rester sous une minute. |

## 4. Measurements attendus par le dashboard

### Partie 2 — M1 (probabilité de panne d'un disque)

| Measurement | Tags | Champs | Panneau |
|---|---|---|---|
| `predictions_panne` | `device_id`, `model` | `proba_panne_7j` (décimal 0–1), `alerte` (entier 0/1), `explication`, `detecte_a` | *Disques les plus à risque (M1)*, e-mail M1 |

Écrire un point par disque et par jour prédit. Le panneau n'affiche que le dernier jour.

### Partie 3 — M3 (anomalies réseau)

| Measurement | Tags | Champs | Panneau |
|---|---|---|---|
| `anomalies_reseau` | `device_id`, `source` (`gns3` / `simulateur`), `modele` | `score` (décimal, plus grand = plus anormal), `anomalie` (entier 0/1), `explication`, `detecte_a` | *Anomalies détectées*, *Équipements les plus souvent anormaux*, e-mail M3 |

Écrire un point par équipement et par mesure analysée. Sans `explication`, l'e-mail s'appuie sur les champs facultatifs `alerte_regle` (entier 0/1 : interface down ou erreurs), `ecart_cpu` (points), `ecart_in` et `ecart_out` (écarts relatifs, 1,5 = +150 %), calculés par `m3_routeurs.py`.

### Partie 1 — M4 (familles d'incidents syslog)

| Measurement | Tags | Champs | Panneau |
|---|---|---|---|
| `incidents_syslog` | `device_id`, `famille` (nom donné en SCRUM-46) | `nb_messages` (entier), `detecte_a` | *Messages par famille*, *Familles dans le temps*, e-mail M4 |

Écrire un point par routeur, par famille et par fenêtre de temps (par exemple 1 minute), avec le nombre de messages classés dans cette famille. Un e-mail part pour les familles critiques : Interface / lien, Voisinage OSPF, Redémarrage, Ressources CPU / mémoire, Sécurité / connexion (modifiable avec `ALERTES_FAMILLES_M4`).

### Partie 4 — déjà écrits (pour information)

| Measurement | Écrit par | Contenu |
|---|---|---|
| `kpi`, `pannes_jour`, `afr_modele`, `smart_reference`, `smart_non_nul`, `smart_avant_panne` | `failure_stats.py` (SCRUM-39) | statistiques de pannes |
| `m2_comparaison`, `m2_retenu` | `m2_rul.py` (SCRUM-53) | erreurs des 3 modèles de RUL |
| `seuil_alerte`, `seuil_choisi` | `seuil_alerte.py` (SCRUM-54) | précision et rappel par seuil, seuil retenu |
| `alertes_jour`, `predictions_rul` | `m2_streaming.py` (temps réel) et `predire_rul.py` | disques en alerte, RUL prédite, `explication`, `detecte_a` |
| `alertes_envoyees` | `alertes/alerteur.py` (SCRUM-66) | une ligne par alerte envoyée par e-mail : modèle, équipement, explication, délai en secondes |

## 5. Vérifier ce qui a été écrit

Dans InfluxDB (http://localhost:8086) → **Data Explorer** → bucket `maintenance`. Choisis le measurement, puis **Submit**.

Une autre solution consiste à écrire d'abord dans un fichier, pour contrôler les lignes sans InfluxDB : les scripts de la partie 4 acceptent `--no-influx --line-protocol points.txt`.
