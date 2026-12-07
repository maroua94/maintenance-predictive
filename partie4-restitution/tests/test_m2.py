"""Tests M2 : variables, seuil d'alerte — lancer avec : pytest partie4-restitution/tests"""

import os
import sys
from datetime import date, timedelta

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "spark"))
from features import construire_features  # noqa: E402
from seuil_alerte import choisir, compter_par_seuil, metriques  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[1]").appName("tests-m2").getOrCreate()
    yield s
    s.stop()


def test_variables_fenetre_7_jours(spark):
    d0 = date(2026, 1, 1)
    lignes = [(d0 + timedelta(days=i), "A", v) for i, v in enumerate([0, 0, 2, 2, 5, 5, 5, 5, 5, 9])]
    df = spark.createDataFrame(lignes, ["date", "device_id", "smart_5_raw"])
    out, noms = construire_features(df)
    assert noms == ["smart_5", "smart_5_moy7", "smart_5_hausse7"]
    r = out.orderBy("date").collect()
    assert r[4].smart_5_hausse7 == 5.0          # 5 - min(0, 0, 2, 2, 5)
    assert r[9].smart_5_hausse7 == 7.0          # fenêtre des 8 derniers relevés : 2, 2, 5, 5, 5, 5, 5, 9
    assert r[2].smart_5_moy7 == pytest.approx(2 / 3)


def test_valeurs_manquantes(spark):
    df = spark.createDataFrame([(date(2026, 1, 1), "A", None, None)],
                               "date DATE, device_id STRING, smart_197_raw INT, smart_194_raw INT")
    r = construire_features(df)[0].first()
    assert (r.smart_197, r.temperature_c) == (0.0, 30.0)


def test_seuil(spark):
    # disque P tombe en panne : RUL réelle 3, 2, 1, 0 ; prédite 9, 6, 2, 1
    # disque S sain : RUL prédite 30, 30, 5 (une fausse alerte si seuil >= 5)
    d0 = date(2026, 1, 1)
    lignes = [("P", d0 + timedelta(days=i), d0 + timedelta(days=3), 3 - i, float(p))
              for i, p in enumerate([9, 6, 2, 1])]
    lignes += [("S", d0 + timedelta(days=i), None, None, float(p)) for i, p in enumerate([30, 30, 5])]
    schema = "device_id STRING, date DATE, date_panne DATE, rul_jours INT, rul_predit DOUBLE"
    pred = spark.createDataFrame(lignes, schema)
    courbe = {m["seuil"]: m for m in map(metriques, compter_par_seuil(spark, pred, horizon=7, seuils=[2, 5, 6]))}
    assert (courbe[2]["precision"], courbe[2]["rappel"]) == (100.0, 50.0)
    assert (courbe[5]["precision"], courbe[5]["fausses_alertes_pct"]) == (66.7, 100.0)
    assert courbe[6]["rappel"] == 75.0
    assert courbe[2]["anticipation_mediane_jours"] == 1
    assert choisir(list(courbe.values()), "f2")["seuil"] == 6


def test_normaliser_messages_du_streaming(spark):
    """metrics et meta sont des dictionnaires (MapType) dans pipeline_streaming.py."""
    from commun import normaliser
    schema = ("device_id STRING, event_time TIMESTAMP, label INT, "
              "metrics MAP<STRING, DOUBLE>, meta MAP<STRING, STRING>")
    from datetime import datetime
    df = spark.createDataFrame([("ZA1", datetime(2026, 4, 18), None, {"smart_5_raw": 8.0},
                                 {"model": "ST12000NM0008"})], schema)
    r = normaliser(df).first()
    assert (r.date, r.label, r.smart_5_raw, r.smart_197_raw, r.model) == \
        (date(2026, 4, 18), 0, 8.0, None, "ST12000NM0008")


def test_explication_des_alertes(spark):
    from predire_rul import SANS_CAUSE, expliquer
    schema = ("device_id STRING, alerte INT, smart_5 DOUBLE, smart_5_hausse7 DOUBLE, "
              "smart_197 DOUBLE, smart_197_hausse7 DOUBLE")
    df = spark.createDataFrame([("A", 1, 128.0, 96.0, 16.0, 16.0), ("B", 1, 0.0, 0.0, 0.0, 0.0),
                                ("C", 0, 50.0, 50.0, 0.0, 0.0)], schema)
    r = {x.device_id: x.explication for x in expliquer(df).collect()}
    assert r["A"] == "secteurs réalloués : 128 (+96 en 7 j) ; secteurs en attente : 16 (+16 en 7 j)"
    assert r["B"] == SANS_CAUSE and r["C"] is None
