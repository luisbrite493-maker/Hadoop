#!/usr/bin/env bash
# Flujo completo automatizado, sin pasos manuales:
#   API -> productor Kafka (1 ciclo) -> Spark captura (once) -> Spark indicadores
#   -> JSON persistente -> Google Sheets (+ verificacion) -> Looker Studio
# Ejecutable a mano o desde cron. No ejecutar mientras 03_captura_spark.sh este
# corriendo en modo continuo (ambos usan el mismo checkpoint).
source "$(dirname "$0")/comun.sh"
DIR="$(dirname "$0")"
INICIO=$(date +%s)

if $DOCKER exec spark-master sh -c 'ps | grep -v grep | grep -q captura_streaming'; then
  echo "[INFO] Hay una captura en modo continuo activa: se omite la captura 'once'."
  OMITIR_CAPTURA=1
fi

"$DIR/04_productor.sh" --ciclos 1
if [ "${OMITIR_CAPTURA:-0}" = "1" ]; then
  echo "Esperando 30 s para que la captura continua procese los mensajes..."; sleep 30
else
  MODO=once "$DIR/03_captura_spark.sh"
fi
"$DIR/05_indicadores.sh"
"$DIR/06_publicar_sheets.sh" --verificar

titulo "Pipeline completado en $(( $(date +%s) - INICIO )) s - $(date '+%Y-%m-%d %H:%M:%S')"
echo "Looker Studio refleja los cambios al actualizar los datos (latencia del conector)."
