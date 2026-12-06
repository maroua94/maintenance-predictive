"""
Job Spark Structured Streaming (partie 1).

Lit en continu les 3 topics Kafka, décode le format JSON commun
(docs/format_json.md) et envoie les messages vers la console ou HDFS.

Avec --m4, chaque log syslog est aussi classé par M4 (famille d'incident).
Le nombre de messages par routeur, par famille et par minute est écrit dans
InfluxDB (measurement incidents_syslog, docs/format_influxdb.md).

Avec --m3, chaque relevé SNMP des routeurs est analysé par M3 (partie 3) :
score d'anomalie et alerte écrits dans InfluxDB (measurement anomalies_reseau).

Avec --m1, chaque relevé SMART des disques reçoit une probabilité de panne dans
7 jours (M1, partie 2) et, en cas d'alerte, ses 3 causes principales (SHAP) :
résultats écrits dans InfluxDB (measurement predictions_panne).

Lancement (depuis spark-master) :
    /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
        --conf spark.jars.ivy=/tmp/.ivy2 \
        /opt/streaming/pipeline_streaming.py --sortie hdfs --m4 --m3 --m1 --influx-token <token>
"""

import argparse
import os
import sys
from datetime import datetime, timezone

from pyspark import SparkFiles
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, MapType, StringType,
                               StructField, StructType)

TOPICS = "servers-smart,network-metrics,network-syslog"
MODELE_M4 = "modele_m4.json"
MODELE_M3 = "modele_m3.json"

# Structure commune des messages Kafka (version 1.0)
SCHEMA = StructType([
    StructField("schema_version", StringType()),
    StructField("source", StringType()),
    StructField("type", StringType()),
    StructField("device_id", StringType()),
    StructField("device_type", StringType()),
    StructField("timestamp", StringType()),
    StructField("metrics", MapType(StringType(), DoubleType())),
    StructField("meta", MapType(StringType(), StringType())),
    StructField("message", StringType()),
    StructField("severity", IntegerType()),
    StructField("label", IntegerType()),
])


def lire_kafka(spark, serveurs, depart):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", serveurs)
        .option("subscribe", TOPICS)
        .option("startingOffsets", depart)
        .option("failOnDataLoss", "false")
        .load()
    )


def decoder(brut):
    """Transforme la valeur Kafka (octets JSON) en colonnes du format commun."""
    messages = (
        brut.select(
            F.col("topic"),
            F.from_json(F.col("value").cast("string"), SCHEMA).alias("m"),
        )
        .select("topic", "m.*")
        .withColumn("event_time", F.to_timestamp("timestamp"))
    )
    # Message illisible ou incomplet : on l'écarte
    return messages.filter(F.col("device_id").isNotNull() & F.col("event_time").isNotNull())


def ecrire(messages, sortie, hdfs, checkpoint):
    if sortie == "console":
        requete = (
            messages.select("topic", "device_id", "event_time", "metrics", "message", "severity")
            .writeStream.format("console")
            .option("truncate", "false")
            .option("numRows", 20)
        )
    else:
        requete = (
            messages.withColumn("jour", F.to_date("event_time"))
            .writeStream.format("parquet")
            .option("path", hdfs)
            .option("checkpointLocation", checkpoint)
            .partitionBy("type", "jour")
        )
    return requete.outputMode("append").trigger(processingTime="10 seconds").start()


def famille_m4(message):
    """Exécutée sur les workers : classeur_m4 et le modèle y sont envoyés par addPyFile / addFile."""
    from classeur_m4 import famille
    return famille(SparkFiles.get(MODELE_M4), message)


def compter_incidents(messages):
    """Nombre de logs par minute, par routeur et par famille d'incident."""
    famille = F.udf(famille_m4, StringType())
    return (
        messages.filter((F.col("type") == "syslog") & F.col("message").isNotNull())
        .withColumn("famille", famille("message"))
        .withWatermark("event_time", "2 minutes")
        .groupBy(F.window("event_time", "1 minute"), "device_id", "famille")
        .count()
    )


def ecrire_incidents(args):
    from influx import envoyer, ligne

    def traiter(lot, numero):
        lignes = []
        for r in lot.select("device_id", "famille", "count",
                            F.col("window.start").cast("long").alias("debut")).collect():
            debut = datetime.fromtimestamp(r["debut"], timezone.utc)
            lignes.append(ligne("incidents_syslog", {"device_id": r["device_id"], "famille": r["famille"]},
                                {"nb_messages": int(r["count"])}, debut))
        if lignes:
            print(f"M4, lot {numero} : {len(lignes)} points (routeur, famille, minute)")
            envoyer(lignes, args)

    return traiter


def demarrer_m4(spark, messages, args):
    spark.sparkContext.addPyFile(os.path.join(args.code_m4, "pretraitement.py"))
    spark.sparkContext.addPyFile(os.path.join(args.code_m4, "classeur_m4.py"))
    spark.sparkContext.addFile(os.path.join(args.code_m4, MODELE_M4))
    # Mode update : chaque lot réécrit le total à jour des minutes modifiées
    return (
        compter_incidents(messages).writeStream
        .outputMode("update")
        .option("checkpointLocation", args.checkpoint_m4)
        .foreachBatch(ecrire_incidents(args))
        .trigger(processingTime="10 seconds")
        .start()
    )


def ecrire_anomalies(args):
    """Exécutée sur le driver : le détecteur garde en mémoire les 5 dernières minutes de chaque routeur."""
    from detecteur_m3 import DetecteurM3
    from influx import envoyer, ligne

    detecteur = DetecteurM3(os.path.join(args.code_m3, MODELE_M3))

    def traiter(lot, numero):
        lignes, alertes = [], 0
        for r in lot.select("device_id", "source", "event_time", "metrics").orderBy("event_time").collect():
            instant = r["event_time"].replace(tzinfo=timezone.utc)
            resultat = detecteur.traiter(r["device_id"], instant.timestamp(), r["metrics"] or {})
            alertes += resultat["anomalie"]
            etiquettes = {"device_id": r["device_id"], "source": r["source"], "modele": "isolation_forest_regle"}
            champs = {"score": resultat["score"], "anomalie": resultat["anomalie"]}
            lignes.append(ligne("anomalies_reseau", etiquettes, champs, instant))
        if lignes:
            print(f"M3, lot {numero} : {len(lignes)} relevés, {alertes} en anomalie")
            envoyer(lignes, args)

    return traiter


def demarrer_m3(messages, args):
    sys.path.insert(0, args.code_m3)
    releves = messages.filter((F.col("type") == "snmp") & (F.col("source") == "gns3"))
    return (
        releves.writeStream
        .option("checkpointLocation", args.checkpoint_m3)
        .foreachBatch(ecrire_anomalies(args))
        .trigger(processingTime="10 seconds")
        .start()
    )


def lire_arguments():
    parser = argparse.ArgumentParser(description="Lecture continue des topics Kafka")
    parser.add_argument("--kafka", default="kafka:29092", help="adresse interne de Kafka")
    parser.add_argument("--depart", choices=["latest", "earliest"], default="latest",
                        help="earliest pour relire tout l'historique des topics")
    parser.add_argument("--sortie", choices=["console", "hdfs"], default="console")
    parser.add_argument("--hdfs", default="hdfs://namenode:9000/data/stream/messages")
    parser.add_argument("--checkpoint", default="hdfs://namenode:9000/checkpoints/streaming")
    parser.add_argument("--m4", action="store_true", help="classer les logs syslog et écrire dans InfluxDB")
    parser.add_argument("--code-m4", default="/opt/m4", help="dossier de classeur_m4.py et du modèle")
    parser.add_argument("--code-influx", default="/opt/partie4", help="dossier de influx.py (partie 4)")
    parser.add_argument("--checkpoint-m4", default="hdfs://namenode:9000/checkpoints/m4")
    parser.add_argument("--m3", action="store_true", help="détecter les anomalies des routeurs et écrire dans InfluxDB")
    parser.add_argument("--code-m3", default="/opt/m3", help="dossier de detecteur_m3.py et du modèle")
    parser.add_argument("--checkpoint-m3", default="hdfs://namenode:9000/checkpoints/m3")
    parser.add_argument("--m1", action="store_true", help="prédire les pannes de disques et écrire dans InfluxDB")
    parser.add_argument("--code-m1", default="/opt/m1", help="dossier de m1_streaming.py et du modèle (partie 2)")
    parser.add_argument("--checkpoint-m1", default="hdfs://namenode:9000/checkpoints/m1")
    args, _ = parser.parse_known_args()
    if args.m4 or args.m3 or args.m1:
        sys.path.insert(0, args.code_influx)
        from influx import ajouter_options_influx
        ajouter_options_influx(parser)
    return parser.parse_args()


def main():
    args = lire_arguments()
    spark = (
        SparkSession.builder
        .appName("pipeline-streaming")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.hadoop.dfs.replication", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    messages = decoder(lire_kafka(spark, args.kafka, args.depart))
    ecrire(messages, args.sortie, args.hdfs, args.checkpoint)
    if args.m4:
        demarrer_m4(spark, messages, args)
    if args.m3:
        demarrer_m3(messages, args)
    if args.m1:
        sys.path.insert(0, args.code_m1)
        from m1_streaming import demarrer_m1
        demarrer_m1(spark, messages, args)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
