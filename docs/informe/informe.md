---
title: "Calidad del aire y radiación UV en ciudades de Chile: prototipo Big Data con Kafka y Spark en AWS EC2"
subtitle: "Examen final – Big Data · Universidad de Las Américas (UDLA)"
author: "Luis Briones · Modalidad presencial"
date: "Diciembre de 2026 · Repositorio: https://github.com/luisbrite493-maker/Hadoop · Dashboard: https://datastudio.google.com/reporting/4775a616-1daf-40b6-b00a-12e7ab585805"
lang: es-CL
---

# 1. Problema y API seleccionada

**Problema.** Chile enfrenta dos riesgos ambientales con geografías opuestas. En el centro-sur (Chillán, Temuco, Osorno, Coyhaique), la calefacción a leña eleva el material particulado fino (PM2.5) sobre los límites sanitarios. En el norte (Arica, Calama, Antofagasta), la radiación ultravioleta alcanza en verano niveles «extremos». Las fuentes suelen tratar ambos fenómenos por separado y con formatos distintos.

**Objetivo del prototipo.** Construir un flujo reproducible que capture series horarias para 14 ciudades, de Arica a Coyhaique, las transmita como eventos por Kafka, calcule en Spark dos indicadores comparables de exposición y los publique en un dashboard.

**API.** Se usa *Open-Meteo Air Quality API* (`air-quality-api.open-meteo.com/v1/air-quality`), que entrega estimaciones horarias del modelo CAMS (Copernicus). Se eligió por cuatro razones: (i) es pública y no requiere API key, por lo que no hay secretos en el repositorio; (ii) entrega en una misma respuesta las variables necesarias (`pm2_5`, `pm10`, `uv_index`); (iii) permite pedir historia reciente (`past_days`) y pronóstico, lo que da volumen suficiente para el procesamiento (unos 2.700 eventos por ciclo); y (iv) es distinta de la API USGS usada en clases y en el Ejercicio 4.

**Estructura de datos.** Cada respuesta contiene `utc_offset_seconds` y un objeto `hourly` con arreglos paralelos (`time`, `pm2_5`, `pm10`, `uv_index`). El productor la «aplana» en un evento por (ciudad, hora) con los campos `id_medicion` (= `ciudad_id_hora`), `ciudad`, `region`, `latitud`, `longitud`, `hora_local`, `pm2_5`, `pm10`, `uv_index`, `es_pronostico`, `fecha_captura`, `id_captura` y `ciclo`.

# 2. Arquitectura y decisiones de infraestructura

![Arquitectura del prototipo](arquitectura.png){width=78%}

| Decisión | Justificación y consecuencia |
|---|---|
| **EC2 m7i-flex.large** (2 vCPU, 8 GiB, elegible en la capa gratuita), Ubuntu 24.04, 30 GiB gp3 y 4 GiB de swap, región us-east-1 | Kafka *fast-data-dev* (unos 1,5–2 GiB), Spark *master/worker* y HDFS ocupan entre 5 y 6 GiB; la t3.micro gratuita (1 GiB) termina en OOM. Se eligió la única instancia gratuita con 8 GiB. El swap da margen ante picos, a costa de mayor latencia si se usa. 30 GiB de disco alojan unos 10 GiB de imágenes Docker. |
| **Subconjunto de servicios** del `docker-compose.yml` del fork (namenode, datanode, zookeeper, kafka, spark-master, spark-worker) | Mantiene la infraestructura del curso sin agotar memoria. Hive, Hue, NiFi y StreamSets siguen definidos (`COMPLETO=1`), pero el flujo no los necesita. |
| **Spark 2.4.0 / Scala 2.11** del contenedor y conector `spark-sql-kafka-0-10_2.11:2.4.0` | Es la versión de la imagen `bde2020`. El conector debe coincidir con Spark y Scala. Se usa `--master local[2]` dentro de `spark-master`, igual que en las guías, con un único proceso y paralelismo 2. |
| **Productor en el anfitrión** (Python 3, venv) | El contenedor Spark tiene un Python antiguo. El anfitrión alcanza al broker por la IP anunciada `172.27.1.16:9092` de la red `net_pet`. Como la imagen `fast-data-dev:latest` ignora `KAFKA_ADVERTISED_HOST_NAME`, se agregó `ADV_HOST: 172.27.1.16`. |
| **Volumen bind** `./proyecto/datos ⇄ /data/proyecto` y código montado en solo lectura | Eventos, checkpoint y resultados sobreviven a Ctrl+C, `restart` y `down/up`. Además quedan accesibles desde EC2 sin `docker cp`. Se usan rutas `file://` explícitas porque el contenedor define `fs.defaultFS=hdfs://namenode:8020`. |
| **Security Group** con solo el puerto 22 abierto | La regla «Mi IP» registró la dirección IPv6 del equipo, mientras la conexión salía por IPv4, lo que impedía el acceso. Se dejó SSH 0.0.0.0/0 protegido por el par de claves. Kafka (9092) y las UIs no se exponen. |

**Restricciones.** Hay un solo broker con factor de replicación 1, así que no hay tolerancia a fallos del broker. Spark corre en modo local y no aprovecha el *worker*. La instancia se apaga después de la demostración, por lo que el flujo es por cortes y no un servicio permanente.

# 3. Diseño de la ingesta y el procesamiento

**Productor.** En cada ciclo consulta las 14 ciudades (`past_days=7`, `forecast_days=1`) con 3 reintentos y espera creciente. Descarta las horas sin ninguna variable y marca `es_pronostico` comparando la hora con la hora local de captura. Publica con `acks=all` y clave `ciudad_id`. El tópico `calidad_aire_cl` tiene 3 particiones, y la clave garantiza que todas las horas de una ciudad vayan a la misma partición, conservando su orden. El productor imprime partición y offset por ciudad como evidencia.

**Captura (Spark Structured Streaming).** `readStream.format("kafka")` con `startingOffsets=earliest` solo aplica sin checkpoint previo. `from_json` usa un esquema explícito de 15 campos, de modo que un mensaje mal formado produce un registro nulo que se filtra. Se conservan `partition`, `offset` y `timestamp` de Kafka para la trazabilidad. La escritura es `writeStream.format("json")` particionada por `ciudad_id`, con checkpoint persistente y *trigger* de 10 s. Existe además un modo `once`, que procesa lo pendiente y termina, para la automatización.

**Indicadores (Spark batch).** Lee los eventos y trata las inconsistencias en tres niveles: (1) se excluyen las filas sin `id_medicion` o con `hora_local` inválida; (2) los valores fuera de rango físico (PM2.5 < 0 o > 1000; UV < 0 o > 20) se anulan y se contabilizan, sin eliminar la fila completa; (3) se deduplica. Como cada ciclo vuelve a publicar las horas pasadas y CAMS revisa sus estimaciones, la misma medición llega varias veces. Se aplica `row_number()` sobre `Window.partitionBy("id_medicion").orderBy(fecha_captura desc, kafka_offset desc)` y se conserva **la versión más reciente**. Esto supera a `dropDuplicates`, que no garantiza qué versión queda.

# 4. Definición de los indicadores

**I1 — Excedencia diaria de PM2.5.** *Finalidad:* medir con qué frecuencia la población de cada ciudad respira aire sobre los límites sanitarios. *Variables:* `pm2_5`, `hora_local`, `ciudad_id`. *Procedimiento en Spark:* `groupBy(ciudad_id, fecha)` → `avg(pm2_5)` y `count(pm2_5)`. Un día es válido si tiene al menos 18 horas con dato (75 % de completitud, criterio habitual de las normas de calidad del aire). Sobre los días válidos sin horas de pronóstico se calculan `dias_sobre_guia_oms` (promedio 24 h > 15 µg/m³, guía OMS 2021), `dias_sobre_norma_cl` (> 50 µg/m³, norma primaria DS 12/2011), `pct_dias_sobre_guia_oms`, `pm25_promedio_periodo`, `pm25_max_diario` y `nivel_episodio_max` (Bueno / Regular / Alerta ≥ 80 / Preemergencia ≥ 110 / Emergencia ≥ 170). *Interpretación:* un 100 % indica que todos los días evaluados superaron la recomendación de la OMS. La diferencia entre la guía OMS y la norma chilena muestra la brecha regulatoria. *Relevancia:* identifica las ciudades prioritarias para gestionar episodios y difundir alertas.

**I2 — Exposición a radiación UV muy alta.** *Finalidad:* cuantificar cuántas horas al día la radiación exige protección extra. *Variables:* `uv_index`, `hora_local`. *Procedimiento en Spark:* por ciudad y día se calculan `sum(when(uv ≥ 8))` (categoría OMS «muy alto»), `sum(when(uv ≥ 11))` («extremo»), `sum(when(uv > 0))` (horas diurnas) y `max(uv)`. Por ciudad se obtienen `horas_uv_muy_alto_prom_dia`, `pct_horas_diurnas_uv_muy_alto`, `uv_max_periodo` y su categoría OMS. *Interpretación:* 4 horas diarias con UV ≥ 8 significan que una parte importante de la jornada exige evitar la exposición al sol. *Relevancia:* orienta campañas de fotoprotección y permite contrastar el norte con el sur, donde el riesgo dominante es el PM2.5.

# 5. Persistencia y publicación

`indicadores.py` escribe 4 salidas JSON por línea (`coalesce(1)`) en `/data/proyecto/resultados/`: `indicador_pm25_ciudad`, `indicador_uv_ciudad`, `serie_diaria` (ciudad × día, con la marca `incluye_pronostico`) y `resumen_corte` (registros leídos, válidos, duplicados, únicos, valores anulados y `fecha_corte`). Gracias al volumen, los mismos archivos están en `~/Hadoop/proyecto/datos/resultados` de la instancia. La extracción puede hacerse por `scp` o directamente por el publicador. `05_indicadores.sh` copia un ejemplo de cada salida a `proyecto/ejemplos_json/`, que queda versionado.

**Automatización.** `publicar_sheets.py` lee los `part-*.json` y genera CSV de respaldo (para la importación manual). Luego envía las cuatro tablas en un POST HTTPS a una aplicación web de Google Apps Script (`apps_script_receptor.gs`) instalada en la propia hoja, protegida por una clave compartida que vive solo en `.env.local`. Se descartó la cuenta de servicio de la Sheets API porque Google bloquea la creación de claves en proyectos nuevos (política `iam.disableServiceAccountKeyCreation`). El receptor reemplaza las pestañas `Indicador_PM25`, `Indicador_UV`, `Serie_Diaria` y `Resumen_Corte`, agrega una fila a `Historial_Cortes` y devuelve los valores releídos de la hoja, que el script compara con los JSON. El script no calcula nada: solo traslada valores. `pipeline_automatico.sh` encadena productor → captura `once` → indicadores → publicación → verificación sin pasos manuales, y puede programarse con cron. En Looker Studio, las fuentes de Google Sheets reflejan el nuevo corte al usar «Actualizar datos», sujeto a la caché del conector.

**Dashboard (Looker Studio, público).** Tiene 3 visualizaciones: (V1) barras horizontales de `pct_dias_sobre_guia_oms` para las 14 ciudades; (V2) columnas de `horas_uv_muy_alto_prom_dia` por ciudad; (V3) una serie temporal de `pm25_24h` (media) por fecha con desglose por ciudad. Todas leen directamente los valores calculados por Spark, sin campos calculados en Looker.

# 6. Validación, limitaciones y conclusiones

**Prueba funcional previa (datos simulados).** Antes del despliegue se ejecutaron `captura_streaming.py` (con fuente de archivo en vez de Kafka) e `indicadores.py` sobre 2 ciclos simulados de 14 ciudades × 216 horas, más un mensaje mal formado. Resultados: 6.049 mensajes de entrada y 6.048 escritos (el mal formado se descartó), 3.024 duplicados eliminados conservando la versión del ciclo 2, 3.024 mediciones únicas, 307 valores fuera de rango anulados y 14 ciudades con ambos indicadores. Una segunda ejecución `once` con el mismo checkpoint procesó 0 filas, lo que confirma que no se reprocesan offsets. La verificación de `publicar_sheets.py` detectó correctamente una diferencia inyectada a propósito.

**Validación en AWS (ejecución real).**

| Comprobación | Valor observado | Fuente |
|---|---|---|
| Eventos publicados en Kafka (1 ciclo: 14 ciudades × 192 h) | 2.688 en 3 particiones | salida del productor |
| Registros leídos / válidos / únicos en Spark | 2.688 / 2.688 / 2.688 | `resumen_corte` |
| Inválidos / duplicados / valores anulados (primer corte) | 0 / 0 / 0 | `resumen_corte` |
| Rango temporal | 2026-11-24T00:00 a 2026-12-01T23:00 | `resumen_corte` |
| Ciudades con I1 e I2 | 14 / 14 (7 días válidos cada una) | JSON |
| Ejemplo: `pct_dias_sobre_guia_oms` de Rancagua en Spark = JSON = Sheets = Looker | 28,6 en las cuatro etapas | consola, JSON, Sheets, Looker |
| Verificación automática Sheets vs JSON (14 ciudades × 5 campos) | OK – valores idénticos | `06_publicar_sheets.sh --verificar` |

**Resultados.** Santiago y Calama superaron la guía OMS de PM2.5 el 100 % de los días evaluados (promedios de 23,68 y 18,53 µg/m³), Rancagua el 28,6 % y La Serena el 14,3 %. Ninguna ciudad superó la norma chilena de 50 µg/m³, algo coherente con el verano, cuando no se usa calefacción a leña. En UV, 11 de 14 ciudades alcanzaron la categoría «extremo». Calama encabeza con 6 h diarias con UV ≥ 8 y un máximo de 18,65, y Coyhaique es la única con menos de 1 h diaria. Los indicadores confirman el contraste planteado: en verano, el riesgo dominante en todo el país es la radiación UV.

**Dificultades.** (1) El productor fallaba con `KafkaTimeoutError: Failed to update metadata` porque `fast-data-dev:latest` anunciaba el hostname interno del contenedor; se corrigió con `ADV_HOST` y se verificó con `kafka-broker-api-versions`. (2) Google bloqueó las claves de cuenta de servicio, por lo que la publicación se rediseñó con un receptor Apps Script. (3) La regla SSH «Mi IP» quedó en IPv6. (4) Hubo que compatibilizar el código con Spark 2.4 y el Python del contenedor, y usar rutas `file://` porque `fs.defaultFS` apunta a HDFS.

**Limitaciones.** (1) Los valores de Open-Meteo son estimaciones del modelo CAMS, con unos 40 km de resolución, y no mediciones de estaciones SINCA; pueden subestimar los episodios locales de leña. (2) Hay un solo broker con RF = 1 y Spark en modo local, sin alta disponibilidad. (3) La entrega de extremo a extremo es *at-least-once*, y la unicidad se garantiza en la etapa batch. (4) El dashboard depende de la latencia del conector y no constituye monitoreo en tiempo real.

**Mejoras futuras.** Integrar las mediciones SINCA para calibrar CAMS. Calcular los indicadores en streaming con ventanas y *watermark*. Almacenar el histórico en HDFS o Hive particionado por fecha. Usar un clúster Kafka de 3 brokers. Programar el pipeline con un orquestador como Airflow.

**Conclusión.** El prototipo demuestra un flujo completo y trazable, API → Kafka → Spark → JSON persistente → Sheets → Looker, en el que los dos indicadores se calculan y validan en Spark. El mismo valor puede seguirse desde el offset Kafka hasta la visualización.

**Referencias.** Open-Meteo Air Quality API, https://open-meteo.com/en/docs/air-quality-api · OMS (2021), *WHO global air quality guidelines* · Ministerio del Medio Ambiente, DS 12/2011, norma primaria de calidad ambiental para MP2,5 · OMS (2002), *Global Solar UV Index: A Practical Guide* · Repositorio base: juliopez/Hadoop.
