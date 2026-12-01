#!/usr/bin/env bash
# Variables y funciones comunes a todos los scripts del proyecto.
set -euo pipefail
RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"   # raiz del fork
PROY="$RAIZ/proyecto"
TOPICO="${KAFKA_TOPIC:-calidad_aire_cl}"
VENV="${VENV:-$HOME/kafka-lab-venv}"
SPARK_PKG="org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0"   # Spark 2.4.0 / Scala 2.11
SPARK_SUBMIT='/spark/bin/spark-submit --master "local[2]"'

# docker sin sudo si el usuario pertenece al grupo docker; si no, con sudo
if docker ps >/dev/null 2>&1; then DOCKER="docker"; else DOCKER="sudo docker"; fi
# -t solo si hay terminal (permite usar los scripts desde cron)
if [ -t 1 ]; then TTY="-it"; else TTY="-i"; fi

# Credenciales locales (NO versionadas): SHEETS_ID y GOOGLE_APPLICATION_CREDENTIALS
[ -f "$PROY/.env.local" ] && set -a && . "$PROY/.env.local" && set +a

activar_venv() {
  if [ ! -f "$VENV/bin/activate" ]; then
    echo "[ERROR] No existe el entorno virtual $VENV. Ejecute scripts/00_preparar_ec2.sh"; exit 1
  fi
  # shellcheck disable=SC1091
  . "$VENV/bin/activate"
}

titulo() { echo; echo "==================== $* ===================="; }
