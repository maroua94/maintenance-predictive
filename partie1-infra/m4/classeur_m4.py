"""
Classement d'un log syslog par M4 sans scikit-learn (SCRUM-59).

Le conteneur Spark fournit Python 3.8 sans numpy ni scikit-learn. Le modèle
final (TF-IDF + K-Means) est donc exporté en JSON par exporter_m4.py, puis
appliqué ici en Python pur, avec exactement les mêmes calculs :
- TF-IDF : nombre d'occurrences x idf, puis normalisation L2 ;
- K-Means : centre le plus proche (distance euclidienne).
"""

import json
import math
import re

from pretraitement import nettoyer

# Découpage en mots identique à TfidfVectorizer (token_pattern par défaut)
MOT = re.compile(r"(?u)\b\w\w+\b")


class ClasseurM4:

    def __init__(self, chemin):
        with open(chemin, encoding="utf-8") as fichier:
            modele = json.load(fichier)
        self.vocabulaire = modele["vocabulaire"]
        self.idf = modele["idf"]
        self.centres = modele["centres"]
        self.noms = modele["noms"]
        self.normes = [sum(x * x for x in centre) for centre in self.centres]

    def vecteur(self, texte):
        """Vecteur TF-IDF creux d'un texte nettoyé : {indice du mot: poids}."""
        comptes = {}
        for mot in MOT.findall(texte.lower()):
            indice = self.vocabulaire.get(mot)
            if indice is not None:
                comptes[indice] = comptes.get(indice, 0) + 1
        poids = {i: n * self.idf[i] for i, n in comptes.items()}
        norme = math.sqrt(sum(p * p for p in poids.values()))
        return {i: p / norme for i, p in poids.items()} if norme else {}

    def groupe(self, message):
        v = self.vecteur(nettoyer(message))
        # |v - c|² = |v|² + |c|² - 2 v.c : |v|² ne dépend pas du centre
        distances = [self.normes[g] - 2 * sum(p * centre[i] for i, p in v.items())
                     for g, centre in enumerate(self.centres)]
        return distances.index(min(distances))

    def classer(self, message):
        """Famille d'incident d'un log brut."""
        return self.noms[str(self.groupe(message))]


_classeurs = {}


def famille(chemin, message):
    """Famille d'un log ; le modèle n'est chargé qu'une fois par processus (exécuteurs Spark)."""
    if message is None:
        return None
    if chemin not in _classeurs:
        _classeurs[chemin] = ClasseurM4(chemin)
    return _classeurs[chemin].classer(message)
