#!/usr/bin/env bash
# Inicia Spark Structured Streaming: Kafka -> JSON persistente (/data/proyecto/eventos).
# Modo continuo (demo): queda escuchando; detener con Ctrl+C.
# Modo once:  MODO=once ./03_captura_spark.sh   (procesa lo pendiente y termina)
source "$(dirname "$0")/comun.sh"
titulo "Spark Structured Streaming (modo ${MODO:-continuo}) - topico $TOPICO"
$DOCKER exec $TTY -e KAFKA_TOPIC="$TOPICO" -e MODO="${MODO:-continuo}" spark-master bash -lc \
  "$SPARK_SUBMIT --packages $SPARK_PKG /opt/proyecto/spark/captura_streaming.py"
