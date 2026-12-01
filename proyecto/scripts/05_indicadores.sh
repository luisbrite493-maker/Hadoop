#!/usr/bin/env bash
# Spark batch: eventos JSON -> limpieza, deduplicacion -> 2 indicadores -> JSON.
# Luego copia un ejemplo de cada salida a proyecto/ejemplos_json/ (versionado en GitHub).
source "$(dirname "$0")/comun.sh"
titulo "Spark: calculo de indicadores"
$DOCKER exec $TTY spark-master bash -lc "$SPARK_SUBMIT /opt/proyecto/spark/indicadores.py"

titulo "Resultados JSON en el anfitrion ($PROY/datos/resultados)"
mkdir -p "$PROY/ejemplos_json"
for d in "$PROY"/datos/resultados/*/; do
  n=$(basename "$d"); f=$(ls "$d"part-*.json | head -1)
  cp "$f" "$PROY/ejemplos_json/$n.json"
  printf "  %-24s %5s lineas  %s\n" "$n" "$(wc -l < "$f")" "$f"
done
echo "Ejemplos copiados a proyecto/ejemplos_json/"
