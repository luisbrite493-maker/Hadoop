---
title: "Calidad del aire y radiación UV en ciudades de Chile: prototipo Big Data con Kafka y Spark en AWS EC2"
subtitle: "Examen final – Big Data · Universidad de Las Américas (UDLA)"
author: "[Nombre Apellido 1] · [Nombre Apellido 2] · [Nombre Apellido 3]"
date: "Diciembre de 2026 · Repositorio: https://github.com/[USUARIO]/Hadoop"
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
| **EC2 t3.large** (2 vCPU, 8 GiB), Ubuntu 24.04, 30 GiB gp3 y 4 GiB de swap | Kafka *fast-data-dev* (unos 1,5–2 GiB), Spark *master/worker* y HDFS ocupan entre 5 y 6 GiB; una t3.small (2 GiB) termina en OOM. El swap da margen ante picos, a costa de mayor latencia si se usa. |
| **Subconjunto de servicios** del `docker-compose.yml` del fork (namenode, datanode, zookeeper, kafka, spark-master, spark-worker) | Mantiene la infraestructura del curso sin agotar memoria. Hive, Hue, NiFi y StreamSets siguen definidos (`COMPLETO=1`), pero el flujo no los necesita. |
| **Spark 2.4.0 / Scala 2.11** del contenedor y conector `spark-sql-kafka-0-10_2.11:2.4.0` | Es la versión de la imagen `bde2020`. El conector debe coincidir con Spark y Scala. Se usa `--master local[2]` dentro de `spark-master`, igual que en las guías, con un único proceso y paralelismo 2. |
| **Productor en el anfitrión** (Python 3, venv) | El contenedor Spark tiene un Python antiguo. El anfitrión alcanza al broker por la IP anunciada `172.27.1.16:9092` de la red `net_pet`, de modo que el puerto 9092 no se expone a Internet. |
| **Volumen bind** `./proyecto/datos ⇄ /data/proyecto` y código montado en solo lectura | Eventos, checkpoint y resultados sobreviven a Ctrl+C, `restart` y `down/up`. Además quedan accesibles desde EC2 sin `docker cp`. Se usan rutas `file://` explícitas porque el contenedor define `fs.defaultFS=hdfs://namenode:8020`. |
| **Security Group** con SSH 22 solo desde la IP propia | Superficie mínima. Las UIs (8080, 3030) se abren temporalmente para la demo. |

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

**Automatización.** `publicar_sheets.py` lee los `part-*.json`, genera CSV de respaldo (para la importación manual) y, mediante la Google Sheets API con una cuenta de servicio cuya clave vive fuera del repositorio, reemplaza las pestañas `Indicador_PM25`, `Indicador_UV`, `Serie_Diaria` y `Resumen_Corte`. También agrega una fila a `Historial_Cortes`. El script no calcula nada: solo traslada valores. `pipeline_automatico.sh` encadena productor → captura `once` → indicadores → publicación → verificación sin pasos manuales, y puede programarse con cron. En Looker Studio, las fuentes de Google Sheets reflejan el nuevo corte al usar «Actualizar datos», sujeto a la caché del conector.

**Dashboard.** Tiene 3 visualizaciones: (V1) barras de `pct_dias_sobre_guia_oms` por ciudad ordenadas de norte a sur, con una tabla de días sobre la norma chilena; (V2) barras de `horas_uv_muy_alto_prom_dia` y `uv_max_periodo` por ciudad; (V3) una serie temporal de `pm25_24h` por ciudad con un filtro y una referencia de 15 µg/m³. Las tarjetas muestran `mediciones_unicas` y `fecha_corte`, junto con una nota de que se trata de un corte por lotes.

# 6. Validación, limitaciones y conclusiones

**Prueba funcional previa (datos simulados).** Antes del despliegue se ejecutaron `captura_streaming.py` (con fuente de archivo en vez de Kafka) e `indicadores.py` sobre 2 ciclos simulados de 14 ciudades × 216 horas, más un mensaje mal formado. Resultados: 6.049 mensajes de entrada y 6.048 escritos (el mal formado se descartó), 3.024 duplicados eliminados conservando la versión del ciclo 2, 3.024 mediciones únicas, 307 valores fuera de rango anulados y 14 ciudades con ambos indicadores. Una segunda ejecución `once` con el mismo checkpoint procesó 0 filas, lo que confirma que no se reprocesan offsets. La verificación de `publicar_sheets.py` detectó correctamente una diferencia inyectada a propósito.

**Validación en AWS (ejecución real).**

| Comprobación | Valor observado | Fuente |
|---|---|---|
| Eventos publicados en Kafka (suma de offsets finales) | **[completar]** | `07_verificar.sh` |
| Registros leídos / válidos / únicos en Spark | **[completar]** | `resumen_corte` |
| Duplicados eliminados / valores anulados | **[completar]** | `resumen_corte` |
| Ciudades con I1 e I2 | **[completar]** / 14 | JSON |
| Ejemplo: `pct_dias_sobre_guia_oms` de [ciudad] en Spark = JSON = Sheets = Looker | **[completar]** | consola, JSON, Sheets, Looker |
| Verificación automática Sheets vs JSON | **[OK / n diferencias]** | `06_publicar_sheets.sh --verificar` |
| Archivos disponibles tras `docker compose restart spark-master` | **[sí/no]** | `07_verificar.sh` |

**Dificultades.** Hubo que compatibilizar el código Spark con la versión 2.4 y con el Python 2/3 del contenedor (sin f-strings y con API 2.4). Las rutas locales chocaban con `fs.defaultFS` apuntando a HDFS, lo que se resolvió con el prefijo `file://`. También hubo que tener en cuenta la memoria de la instancia y los permisos de los archivos escritos como root por el contenedor.

**Limitaciones.** (1) Los valores de Open-Meteo son estimaciones del modelo CAMS, con unos 40 km de resolución, y no mediciones de estaciones SINCA; pueden subestimar los episodios locales de leña. (2) Hay un solo broker con RF = 1 y Spark en modo local, sin alta disponibilidad. (3) La entrega de extremo a extremo es *at-least-once*, y la unicidad se garantiza en la etapa batch. (4) El dashboard depende de la latencia del conector y no constituye monitoreo en tiempo real.

**Mejoras futuras.** Integrar las mediciones SINCA para calibrar CAMS. Calcular los indicadores en streaming con ventanas y *watermark*. Almacenar el histórico en HDFS o Hive particionado por fecha. Usar un clúster Kafka de 3 brokers. Programar el pipeline con un orquestador como Airflow.

**Conclusión.** El prototipo demuestra un flujo completo y trazable, API → Kafka → Spark → JSON persistente → Sheets → Looker, en el que los dos indicadores se calculan y validan en Spark. El mismo valor puede seguirse desde el offset Kafka hasta la visualización.

**Referencias.** Open-Meteo Air Quality API, https://open-meteo.com/en/docs/air-quality-api · OMS (2021), *WHO global air quality guidelines* · Ministerio del Medio Ambiente, DS 12/2011, norma primaria de calidad ambiental para MP2,5 · OMS (2002), *Global Solar UV Index: A Practical Guide* · Repositorio base: juliopez/Hadoop.
