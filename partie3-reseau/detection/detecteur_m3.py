"""Détecteur M3 en Python pur, relevé par relevé, pour le job Spark Streaming (aucune dépendance)."""

import json
import math
import statistics
import struct
from collections import defaultdict, deque

MESURES = ("cpu_pct", "in_mbps", "out_mbps")


def _float32(x):
    # Les arbres de scikit-learn comparent les valeurs en simple précision
    return struct.unpack("f", struct.pack("f", x))[0]


def _chemin_moyen(n):
    """Longueur moyenne d'un chemin dans un arbre construit sur n points."""
    if n <= 1:
        return 0.0
    if n == 2:
        return 1.0
    return 2.0 * (math.log(n - 1.0) + 0.5772156649) - 2.0 * (n - 1.0) / n


class DetecteurM3:
    def __init__(self, chemin):
        with open(chemin, encoding="utf-8") as f:
            self.modele = json.load(f)
        self.normalisation = len(self.modele["arbres"]) * _chemin_moyen(self.modele["max_samples"])
        self.historique = defaultdict(deque)
        self.suspects = defaultdict(int)

    def score(self, ecarts):
        x = [_float32((v - m) / e) for v, m, e in
             zip(ecarts, self.modele["moyenne"], self.modele["ecart_type"])]
        total = 0.0
        for arbre in self.modele["arbres"]:
            noeud = 0
            while arbre["gauche"][noeud] != -1:
                if x[arbre["colonne"][noeud]] <= arbre["seuil"][noeud]:
                    noeud = arbre["gauche"][noeud]
                else:
                    noeud = arbre["droite"][noeud]
            total += arbre["longueur"][noeud]
        return 2.0 ** (-total / self.normalisation)

    def _ecarts(self, passe, mesures):
        ecarts = []
        for i, nom in enumerate(MESURES):
            valeurs = [releve[i] for _, releve in passe if releve[i] is not None]
            if mesures[nom] is None or len(valeurs) < self.modele["min_releves"]:
                return None
            mediane = statistics.median(valeurs)
            if nom == "cpu_pct":
                ecarts.append(mesures[nom] - mediane)
            elif mediane == 0:
                return None
            else:
                ecarts.append(mesures[nom] / mediane - 1)
        return ecarts

    def traiter(self, device_id, instant, mesures):
        """instant en secondes, mesures : dictionnaire des métriques SNMP. Les relevés arrivent dans l'ordre."""
        passe = self.historique[device_id]
        while passe and passe[0][0] < instant - self.modele["fenetre_secondes"]:
            passe.popleft()

        ecarts = self._ecarts(passe, mesures)
        score = self.score(ecarts) if ecarts is not None else None
        if score is not None and score > self.modele["seuil"]:
            self.suspects[device_id] += 1
        else:
            self.suspects[device_id] = 0
        passe.append((instant, tuple(mesures.get(nom) for nom in MESURES)))

        alerte_modele = self.suspects[device_id] >= self.modele["persistance"]
        alerte_regle = (mesures.get("if_down") or 0) > 0 or (mesures.get("if_errors") or 0) > 0
        return {"score": score, "alerte_modele": alerte_modele, "alerte_regle": alerte_regle,
                "anomalie": int(alerte_modele or alerte_regle)}
