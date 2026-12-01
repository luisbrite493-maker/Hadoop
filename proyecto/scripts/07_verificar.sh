#!/usr/bin/env bash
# Evidencias para la demo: mensajes en Kafka, offsets, archivos JSON,
# checkpoint y persistencia en el volumen del anfitrion.
source "$(dirname "$0")/comun.sh"

titulo "Kafka: offsets finales por particion ($TOPICO)"
$DOCKER exec kafka bash -lc "kafka-get-offsets --bootstrap-server localhost:9092 --topic $TOPICO 2>/dev/null || \
  kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic $TOPICO --time -1"

titulo "Kafka: 2 mensajes de ejemplo (clave | valor)"
$DOCKER exec kafka bash -lc "kafka-console-consumer --bootstrap-server localhost:9092 --topic $TOPICO \
  --from-beginning --max-messages 2 --property print.key=true --property print.partition=true \
  --property print.offset=true 2>/dev/null" || true

titulo "JSON de eventos escritos por Spark Streaming (dentro del contenedor)"
$DOCKER exec spark-master sh -c 'echo "archivos: $(find /data/proyecto/eventos -name "part-*.json" | wc -l)"; \
  echo "lineas:   $(cat /data/proyecto/eventos/ciudad_id=*/part-*.json 2>/dev/null | wc -l)"; \
  ls /data/proyecto/eventos | head -20'

titulo "Checkpoint de Structured Streaming (offsets/commits)"
$DOCKER exec spark-master sh -c 'ls /data/proyecto/checkpoints/captura/offsets | tail -3; \
  echo "--- ultimo offset registrado:"; f=$(ls /data/proyecto/checkpoints/captura/offsets | sort -n | tail -1); \
  tail -1 /data/proyecto/checkpoints/captura/offsets/$f; echo'

titulo "Los mismos archivos vistos desde el anfitrion EC2 (volumen persistente)"
find "$PROY/datos/resultados" -name 'part-*.json' -exec ls -l {} \; 2>/dev/null || echo "(aun no hay resultados)"
[ -f "$PROY/ejemplos_json/resumen_corte.json" ] && { echo "--- resumen_corte:"; cat "$PROY/ejemplos_json/resumen_corte.json"; } || true
