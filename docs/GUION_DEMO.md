# Guion de la demostración (máximo 10 minutos)

**Preparación previa** (antes de grabar o presentar; no cuenta en el tiempo):
- La instancia EC2 está encendida y la infraestructura levantada (`01_levantar_infra.sh`). El conector Kafka ya fue descargado una vez.
- Tienes tres terminales SSH abiertas (T1, T2 y T3), además del navegador con la consola AWS, Google Sheets y Looker Studio.
- La fuente de Looker está conectada y el dashboard es público.

| Tramo | Tiempo | Qué mostrar | Comando / pantalla |
|---|---|---|---|
| 1. Infraestructura | 0:00–2:00 | Instancia EC2 *running* (tipo y región), fork público en GitHub y contenedores operativos | Consola AWS EC2 · GitHub · T1: `docker ps --format 'table {{.Names}}\t{{.Status}}'` · `./proyecto/scripts/02_crear_topico.sh` (3 particiones) |
| 2. API → Kafka → Spark | 2:00–5:00 | Captura en marcha, productor publicando (partición/offset), micro-lotes de Spark e indicadores calculados | T1: `./proyecto/scripts/03_captura_spark.sh` · T2: `./proyecto/scripts/04_productor.sh` → muestra `particion=… offset=…` · T1: Spark procesa el micro-lote; luego **Ctrl+C** · T2: `./proyecto/scripts/05_indicadores.sh` → tablas **INDICADOR 1** e **INDICADOR 2** y resumen (leídos, duplicados eliminados, únicos). Abre `proyecto/spark/indicadores.py` 20 segundos para mostrar dónde se calcula |
| 3. JSON y persistencia | 5:00–7:00 | Archivos reales dentro de Docker, estructura, persistencia tras reiniciar y extracción | T3: `./proyecto/scripts/07_verificar.sh` · `docker compose restart spark-master` y luego `docker exec spark-master ls /data/proyecto/resultados` (siguen ahí) · `head -2 proyecto/datos/resultados/indicador_pm25_ciudad/part-*.json` |
| 4. Sheets y Looker | 7:00–9:00 | Transferencia automatizada, hoja actualizada y 3 visualizaciones | T2: `./proyecto/scripts/06_publicar_sheets.sh --verificar` → «OK – valores idénticos» · Google Sheets (pestañas y `Historial_Cortes`) · Looker → **Actualizar datos** → V1, V2 y V3 |
| 5. Verificación final | 9:00–10:00 | Mismo valor en las 4 etapas y una limitación | Elige una ciudad (ej. Temuco, `pct_dias_sobre_guia_oms`) y muéstrala en la salida de Spark, el JSON, Sheets y Looker. Limitación: datos modelados CAMS (~40 km), no estaciones SINCA; broker único con RF = 1 |

**Frases clave para explicar:**
- «La clave Kafka es `ciudad_id`, así que todas las horas de una ciudad van a la misma partición y mantienen su orden.»
- «Cada ciclo vuelve a publicar las horas pasadas, así que en Kafka hay duplicados a propósito. Spark los elimina con `row_number()` y conserva la captura más reciente, porque CAMS revisa sus valores.»
- «El checkpoint guarda offsets, no deduplica: por eso la deduplicación ocurre en la etapa batch.»
- «Looker solo visualiza. Los indicadores vienen calculados desde Spark, y el script de verificación compara Sheets con el JSON valor por valor.»
