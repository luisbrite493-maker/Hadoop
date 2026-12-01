# -*- coding: utf-8 -*-
"""
Etapa 1 (Spark Structured Streaming): Kafka -> JSON persistente.

Lee el topico Kafka, interpreta cada mensaje con un esquema explicito,
valida los registros, agrega metadatos de trazabilidad Kafka
(particion, offset, timestamp) y escribe archivos JSON en un directorio
montado como volumen del anfitrion (persisten aunque se detenga Spark
o se recree el contenedor).

Compatible con Spark 2.4.0 / Scala 2.11 y Python 2.7 o 3.x del contenedor
bde2020/spark-master. Ejecutar con:

  /spark/bin/spark-submit --master "local[2]" \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
    /opt/proyecto/spark/captura_streaming.py

Variables de entorno:
  KAFKA_BOOTSTRAP_SPARK  (kafka:9092)
  KAFKA_TOPIC            (calidad_aire_cl)
  DATA_DIR               (/data/proyecto)
  MODO                   continuo (default) | once  -> procesa lo pendiente y termina
  INTERVALO_TRIGGER      (10 seconds)
"""
from __future__ import print_function

import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import (StructType, StructField, StringType,
                               DoubleType, BooleanType, LongType)

BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "calidad_aire_cl")
DATA_DIR = os.getenv("DATA_DIR", "/data/proyecto")
MODO = os.getenv("MODO", "continuo")
INTERVALO = os.getenv("INTERVALO_TRIGGER", "10 seconds")

# Prefijo file:// explicito: el contenedor define fs.defaultFS=hdfs://namenode:8020
# y sin el prefijo Spark podria resolver la ruta en HDFS en vez del volumen local.
SALIDA = "file://" + DATA_DIR + "/eventos"                  # JSON por linea, particionado por ciudad
CHECKPOINT = "file://" + DATA_DIR + "/checkpoints/captura"  # progreso de offsets (persistente)

ESQUEMA = StructType([
    StructField("id_medicion", StringType()),
    StructField("ciudad_id", StringType()),
    StructField("ciudad", StringType()),
    StructField("region", StringType()),
    StructField("latitud", DoubleType()),
    StructField("longitud", DoubleType()),
    StructField("hora_local", StringType()),
    StructField("pm2_5", DoubleType()),
    StructField("pm10", DoubleType()),
    StructField("uv_index", DoubleType()),
    StructField("es_pronostico", BooleanType()),
    StructField("fecha_captura", StringType()),
    StructField("id_captura", StringType()),
    StructField("ciclo", LongType()),
    StructField("fuente", StringType()),
])


def main():
    spark = (SparkSession.builder
             .appName("CalidadAire_Captura_Kafka")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    print("[captura] broker=%s topico=%s salida=%s checkpoint=%s modo=%s"
          % (BROKER, TOPICO, SALIDA, CHECKPOINT, MODO))

    entrada = (spark.readStream
               .format("kafka")
               .option("kafka.bootstrap.servers", BROKER)
               .option("subscribe", TOPICO)
               .option("startingOffsets", "earliest")   # solo aplica sin checkpoint previo
               .option("failOnDataLoss", "false")
               .load())

    # value (bytes) -> JSON -> columnas; se conservan metadatos Kafka para trazabilidad
    eventos = (entrada
               .select(from_json(col("value").cast("string"), ESQUEMA).alias("e"),
                       col("partition").alias("kafka_particion"),
                       col("offset").alias("kafka_offset"),
                       col("timestamp").cast("string").alias("kafka_timestamp"))
               .select("e.*", "kafka_particion", "kafka_offset", "kafka_timestamp")
               .withColumn("procesado_spark", current_timestamp().cast("string")))

    # Validacion minima en la captura: mensajes no parseables o sin claves se descartan.
    validos = eventos.filter(col("id_medicion").isNotNull()
                             & col("ciudad_id").isNotNull()
                             & col("hora_local").isNotNull())

    escritor = (validos.writeStream
                .format("json")
                .outputMode("append")
                .partitionBy("ciudad_id")
                .option("path", SALIDA)
                .option("checkpointLocation", CHECKPOINT))

    if MODO == "once":
        escritor = escritor.trigger(once=True)
    else:
        escritor = escritor.trigger(processingTime=INTERVALO)

    consulta = escritor.start()
    try:
        consulta.awaitTermination()
    except KeyboardInterrupt:
        print("[captura] detenida por el usuario")
    finally:
        if consulta.isActive:
            consulta.stop()
        ultimo = consulta.lastProgress
        if ultimo:
            print("[captura] ultimo micro-lote: batchId=%s filas=%s"
                  % (ultimo.get("batchId"), ultimo.get("numInputRows")))
        spark.stop()


if __name__ == "__main__":
    main()
