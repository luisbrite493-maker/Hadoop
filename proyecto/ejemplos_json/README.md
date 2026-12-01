# JSON de ejemplo producidos por Spark

`proyecto/scripts/05_indicadores.sh` copia aquí, en cada ejecución, el primer
`part-*.json` de cada salida de `indicadores.py`:

| Archivo | Origen en Docker (`spark-master`) |
|---|---|
| `indicador_pm25_ciudad.json` | `/data/proyecto/resultados/indicador_pm25_ciudad/part-*.json` |
| `indicador_uv_ciudad.json` | `/data/proyecto/resultados/indicador_uv_ciudad/part-*.json` |
| `serie_diaria.json` | `/data/proyecto/resultados/serie_diaria/part-*.json` |
| `resumen_corte.json` | `/data/proyecto/resultados/resumen_corte/part-*.json` |

Formato: JSON por línea (un objeto por fila), que es el formato nativo de Spark.
Versionar después de ejecutar: `git add proyecto/ejemplos_json && git commit -m "JSON reales de Spark"`.
