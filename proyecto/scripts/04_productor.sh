#!/usr/bin/env bash
# Ejecuta el productor Kafka (anfitrion). Argumentos se pasan al script Python:
#   ./04_productor.sh                       1 ciclo
#   ./04_productor.sh --ciclos 3 --intervalo 120
source "$(dirname "$0")/comun.sh"
activar_venv
export KAFKA_TOPIC="$TOPICO"
export KAFKA_BOOTSTRAP_HOST="${KAFKA_BOOTSTRAP_HOST:-localhost:9092}"
titulo "Productor Open-Meteo -> Kafka ($KAFKA_BOOTSTRAP_HOST / $TOPICO)"
python "$PROY/productor/productor_calidad_aire.py" "$@"
