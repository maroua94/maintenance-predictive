"""
Prédiction M1 et explication SHAP sans xgboost ni numpy (SCRUM-63).

Le conteneur Spark fournit Python sans xgboost. Le modèle M1 (XGBoost) est donc
exporté en JSON par exporter_m1.py, puis appliqué ici en Python pur :
- prédiction : somme des feuilles atteintes dans les 300 arbres, puis sigmoïde ;
- SHAP : valeurs exactes de Shapley de chaque arbre, avec la même espérance que
  TreeExplainer (moyenne des branches pondérée par le nombre d'exemples vus à
  l'entraînement). Ce calcul plus coûteux n'est fait que pour les alertes.
"""

import json
import math
import struct
from itertools import combinations


def float32(x):
    """XGBoost compare les valeurs en simple précision."""
    return struct.unpack("f", struct.pack("f", x))[0]


class Arbre:

    def __init__(self, a):
        self.gauche = a["gauche"]
        self.droite = a["droite"]
        self.variable = a["variable"]
        # Les seuils du JSON sont des float32 écrits en décimal : on les remet en float32
        self.seuil = [float32(s) for s in a["seuil"]]
        self.defaut_gauche = a["defaut_gauche"]
        self.couverture = a["couverture"]
        self.valeur = a["valeur"]
        self.variables = sorted({self.variable[n] for n in range(len(self.gauche)) if self.gauche[n] != -1})

    def suivant(self, n, x):
        v = x[self.variable[n]]
        if v is None or v != v:      # valeur manquante : branche par défaut
            return self.gauche[n] if self.defaut_gauche[n] else self.droite[n]
        return self.gauche[n] if float32(v) < self.seuil[n] else self.droite[n]

    def feuille(self, x):
        n = 0
        while self.gauche[n] != -1:
            n = self.suivant(n, x)
        return self.valeur[n]

    def esperance(self, x, connues, n=0):
        """Valeur moyenne de l'arbre quand seules les variables `connues` sont fixées."""
        if self.gauche[n] == -1:
            return self.valeur[n]
        if self.variable[n] in connues:
            return self.esperance(x, connues, self.suivant(n, x))
        g, d = self.gauche[n], self.droite[n]
        cg, cd = self.couverture[g], self.couverture[d]
        return (cg * self.esperance(x, connues, g) + cd * self.esperance(x, connues, d)) / (cg + cd)

    def shap(self, x):
        """Contribution de chaque variable de l'arbre (valeurs de Shapley exactes)."""
        m = len(self.variables)
        poids = [math.factorial(k) * math.factorial(m - k - 1) / math.factorial(m) for k in range(m)]
        cache = {}

        def e(sous_ensemble):
            if sous_ensemble not in cache:
                cache[sous_ensemble] = self.esperance(x, sous_ensemble)
            return cache[sous_ensemble]

        contributions = {}
        for i in self.variables:
            autres = [j for j in self.variables if j != i]
            total = 0.0
            for k in range(m):
                for s in combinations(autres, k):
                    s = frozenset(s)
                    total += poids[k] * (e(s | {i}) - e(s))
            contributions[i] = total
        return contributions


class PredicteurM1:

    def __init__(self, chemin):
        with open(chemin, encoding="utf-8") as fichier:
            modele = json.load(fichier)
        self.variables = modele["variables"]
        self.libelles = modele["libelles"]
        self.seuil = modele["seuil"]
        self.marge_base = modele["marge_base"]
        self.arbres = [Arbre(a) for a in modele["arbres"]]

    def marge(self, x):
        return self.marge_base + sum(a.feuille(x) for a in self.arbres)

    def proba(self, x):
        """x : liste des 11 variables dans l'ordre de self.variables."""
        return 1.0 / (1.0 + math.exp(-self.marge(x)))

    def contributions(self, x):
        total = [0.0] * len(self.variables)
        for a in self.arbres:
            for i, c in a.shap(x).items():
                total[i] += c
        return total

    def top_causes(self, x, n=3):
        """Les n variables qui poussent le plus vers la panne, en libellés lisibles."""
        c = self.contributions(x)
        ordre = sorted(range(len(c)), key=lambda i: c[i], reverse=True)[:n]
        return ", ".join(self.libelles[self.variables[i]] for i in ordre if c[i] > 0)
