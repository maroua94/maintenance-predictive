# Scénarios syslog pour M4 (SCRUM-43)

Logs réels provoqués sur les routeurs R1, R2 et R3 (GNS3) le 1er décembre 2026. Ils sont passés par le collecteur syslog, Kafka (`network-syslog`) et le job streaming, puis stockés dans HDFS : `/data/stream/messages/type=syslog/jour=2026-12-01`.

## Fichier des scénarios

`scenarios_m4.csv` contient une paire de lignes `debut` et `fin` par essai.

| Colonne | Contenu |
|---|---|
| heure_utc | Heure UTC, même référence que `event_time` dans HDFS |
| routeur | Routeur sur lequel l'action a été faite |
| scenario | `shutdown_noshutdown`, `coupure_cable`, `reload`, `changement_config`, `echec_connexion` |
| element | Interface (`f1/0`), lien (`R1-R2`) ou `telnet` pour les échecs de connexion |
| repere | `debut` ou `fin` (`T0` pour la première ligne) |
| essai | Numéro de l'essai pour ce routeur et ce scénario |

Règles d'étiquetage :

- Une fenêtre va de `debut` à `fin` plus 60 secondes, le temps du retour d'OSPF à `FULL`.
- On étiquette les logs dont `device_id` est le routeur de la ligne. Pour `coupure_cable`, les deux routeurs du lien (`R1-R2` : R1 et R2).
- Tout ce qui précède la ligne `T0` (10:33:04) est de la préparation : configuration des accès telnet, essais de connexion. Ces logs ne sont pas des scénarios.
- Les heures viennent des logs : `debut` quelques secondes avant la première trace de l'action, `fin` juste avant la remise en service.
- Les logs de routeurs voisins causés par un scénario (par exemple `Dead timer expired` sur R2 quand R1 redémarre) ne sont pas dans la fenêtre du voisin. À traiter comme une conséquence si besoin.

## Scénarios

| Scénario | Action | Essais | Messages observés |
|---|---|---|---|
| `shutdown_noshutdown` | `shutdown` puis `no shutdown` de `FastEthernet1/0` | 2 par routeur | `LINK-5-CHANGED`, `LINEPROTO-5-UPDOWN`, `OSPF-5-ADJCHG`, `LINK-3-UPDOWN` (gravité 3 au retour), `SYS-5-CONFIG_I` |
| `coupure_cable` | Câble supprimé dans GNS3 puis remis : R1-R2 (f1/0 et f1/0), R2-R3 (f1/1 et f1/0), R3-R1 (f1/1 et f1/1) | 2 par câble | `OSPF-5-ADJCHG` seulement : `FULL to DOWN, Dead timer expired` environ 40 s après la coupure sur les deux routeurs, puis `LOADING to FULL` au retour |
| `reload` | `reload`, puis redémarrage du routeur dans GNS3 | 2 par routeur | `SYS-5-RELOAD`, puis au redémarrage `SYS-5-CONFIG_I` (Configured from memory), `SYS-5-RESTART`, lignes de version, `SNMP-5-COLDSTART`, `SYS-6-LOGGINGHOST_STARTSTOP`, `LINEPROTO-5-UPDOWN`, `OSPF-5-ADJCHG` |
| `changement_config` | `conf t` puis `exit`, sans modification | 2 par routeur | `SYS-5-CONFIG_I` |
| `echec_connexion` | Connexion telnet avec l'utilisateur `admin` et un mauvais mot de passe | 2 par routeur | `SEC_LOGIN-4-LOGIN_FAILED` (gravité 4), `Reason: ... BadPassword`, `Source: UNKNOWN` |

Nombre de logs par fenêtre : 6 à 9 pour `shutdown_noshutdown`, 4 pour `coupure_cable`, 13 à 15 pour `reload`, 1 pour `changement_config` et 1 pour `echec_connexion`.

## Points d'attention

- `event_time` est l'heure de réception sur la VM (UTC). Les horloges des routeurs ne sont pas synchronisées (12 à 16 minutes de retard). L'heure écrite dans le texte de certains messages, par exemple `at 09:58:23 UTC`, est celle du routeur : ne pas l'utiliser.
- Essai 1 de `shutdown_noshutdown` : f1/0 coupé sur les 3 routeurs en même temps (10:34:46 à 10:38:32). Les logs de voisinage se mélangent entre routeurs. L'essai 2 est fait un routeur à la fois.
- Essai 1 de `reload` : R1 est resté éteint de 12:27:57 à 16:31:53 (4 h) et R2 de 16:21:23 à 16:32:45 (11 min), parce que GNS3 éteint le routeur au `reload` et qu'il a été relancé tard. Les autres redémarrages durent 30 à 47 secondes.
- Les coupures de câble durent de 2 à 8 minutes. Les interfaces restent up pendant la coupure : aucun log `LINK`, seul OSPF la signale.
- Des `Dead timer expired` sont apparus sans action de notre part vers 11:18:50 (R2 et R3) et 11:20:47 (R3). Probablement une instabilité de GNS3. Ils ne sont dans aucune fenêtre.
- `SYS-5-CONFIG_I` apparaît dans plusieurs scénarios (`shutdown_noshutdown`, `reload`, `changement_config`). Il ne suffit pas à identifier un changement de config.
- Les `SEC_LOGIN` ne contiennent pas l'adresse source (`UNKNOWN`).
