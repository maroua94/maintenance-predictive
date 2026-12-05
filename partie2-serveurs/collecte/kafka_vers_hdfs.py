"""
Kafka -> HDFS pour les relevés SMART (partie 2).

Lit le topic servers-smart, remet chaque message dans les colonnes Backblaze
(serial_number, date, model, capacity_bytes, failure, smart_*_raw) et l'ajoute
en Parquet dans HDFS, partitionné par date. nettoyage_smart.py lit ensuite ce
dossier avec ses valeurs par défaut.

Par défaut, le job lit tous les messages disponibles puis s'arrête ; le
checkpoint retient où il s'est arrêté, donc un nouveau lancement n'écrit que
les nouveaux messages. --continu le laisse tourner en permanence.

Lancement (depuis spark-master) :
    /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
        --conf spark.jars.ivy=/tmp/.ivy2 \
        /tmp/kafka_vers_hdfs.py
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, MapType,
                               StringType, StructField, StructType)

SMART = ["smart_5_raw", "smart_9_raw", "smart_187_raw",
         "smart_194_raw", "smart_197_raw", "smart_198_raw"]

# Partie du format commun (docs/format_json.md) utile pour les disques
SCHEMA = StructType([
    StructField("source", StringType()),
    StructField("type", StringType()),
    StructField("device_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("metrics", MapType(StringType(), DoubleType())),
    StructField("meta", StructType([
        StructField("model", StringType()),
        StructField("capacity_bytes", LongType()),
    ])),
    StructField("label", IntegerType()),
])


def lire_kafka(spark, serveurs, topic):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", serveurs)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )


def decoder(brut):
    """Message JSON -> une ligne au format des CSV Backblaze."""
    m = brut.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("m")).select("m.*")
    # Message illisible ou d'une autre source : on l'écarte
    m = m.filter((F.col("source") == "backblaze") & (F.col("type") == "smart")
                 & F.col("device_id").isNotNull())
    return (
        m.select(
            F.col("device_id").alias("serial_number"),
            F.to_date(F.to_timestamp("timestamp")).alias("date"),
            F.col("meta.model").alias("model"),
            F.col("meta.capacity_bytes").alias("capacity_bytes"),
            F.col("label").alias("failure"),
            *[F.col("metrics")[c].alias(c) for c in SMART],
        )
        .filter(F.col("date").isNotNull())
    )


def ecrire(df, sortie, checkpoint, continu):
    requete = (
        df.writeStream.format("parquet")
        .option("path", sortie)
        .option("checkpointLocation", checkpoint)
        .partitionBy("date")
        .outputMode("append")
    )
    if continu:
        requete = requete.trigger(processingTime="30 seconds")
    else:
        requete = requete.trigger(availableNow=True)
    return requete.start()


def lire_arguments():
    parser = argparse.ArgumentParser(description="Relevés SMART : Kafka -> HDFS (Parquet)")
    parser.add_argument("--kafka", default="kafka:29092", help="adresse interne de Kafka")
    parser.add_argument("--topic", default="servers-smart")
    parser.add_argument("--sortie", default="hdfs://namenode:9000/data/smart/raw")
    parser.add_argument("--checkpoint", default="hdfs://namenode:9000/checkpoints/smart-raw")
    parser.add_argument("--continu", action="store_true",
                        help="tourner en permanence au lieu de s'arrêter après les messages disponibles")
    return parser.parse_args()


def main():
    args = lire_arguments()
    spark = (
        SparkSession.builder
        .appName("kafka-vers-hdfs-smart")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.hadoop.dfs.replication", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    requete = ecrire(decoder(lire_kafka(spark, args.kafka, args.topic)),
                     args.sortie, args.checkpoint, args.continu)
    requete.awaitTermination()

    brut = spark.read.parquet(args.sortie)
    print("---- Relevés SMART dans HDFS ----")
    print(f"dossier : {args.sortie}")
    print(f"lignes : {brut.count()}, disques : {brut.select('serial_number').distinct().count()}")
    brut.groupBy("date").count().orderBy("date").show(40)

    spark.stop()


if __name__ == "__main__":
    main()
