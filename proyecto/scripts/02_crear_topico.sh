#!/usr/bin/env bash
# Crea (si no existe) y describe el topico Kafka del proyecto.
source "$(dirname "$0")/comun.sh"
titulo "Topico $TOPICO"
$DOCKER exec kafka bash -lc "kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic $TOPICO --partitions 3 --replication-factor 1 && \
  kafka-topics --bootstrap-server localhost:9092 --describe --topic $TOPICO"
