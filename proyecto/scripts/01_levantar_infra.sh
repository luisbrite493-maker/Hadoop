#!/usr/bin/env bash
# Levanta la infraestructura del fork. Por defecto solo los servicios que usa el flujo
# (HDFS, ZooKeeper, Kafka, Spark) para no agotar la memoria de la instancia.
# Para levantar TODO el stack del curso: COMPLETO=1 ./01_levantar_infra.sh
source "$(dirname "$0")/comun.sh"
cd "$RAIZ"
mkdir -p "$PROY/datos"

SERVICIOS="namenode datanode zookeeper kafka spark-master spark-worker"
[ "${COMPLETO:-0}" = "1" ] && SERVICIOS=""

titulo "docker compose up -d ${SERVICIOS:-(todos)}"
# shellcheck disable=SC2086
$DOCKER compose -f docker-compose.yml --env-file hadoop-hive.env up -d $SERVICIOS

titulo "Esperando a Kafka (fast-data-dev puede tardar 1-2 min)"
for i in $(seq 1 40); do
  if $DOCKER exec kafka bash -lc 'kafka-topics --bootstrap-server localhost:9092 --list' >/dev/null 2>&1; then
    echo "Kafka responde (intento $i)"; break
  fi
  sleep 5; [ "$i" = 40 ] && { echo "[ERROR] Kafka no responde"; exit 1; }
done

titulo "Estado de los contenedores"
$DOCKER ps --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'
titulo "Volumen persistente montado en spark-master"
$DOCKER exec spark-master sh -c 'ls -la /data/proyecto /opt/proyecto/spark'
