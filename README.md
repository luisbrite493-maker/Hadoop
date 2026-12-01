# Calidad del aire y radiación UV en ciudades de Chile
### Prototipo Big Data: Open-Meteo → Kafka → Spark → JSON → Google Sheets → Looker Studio

**Examen final – Big Data – Universidad de Las Américas (UDLA)**
Fork de [juliopez/Hadoop](https://github.com/juliopez/Hadoop) desplegado en AWS EC2.

| Integrante | Rol |
|---|---|
| **Luis Briones** | Desarrollo completo (individual) · modalidad presencial |

| Entregable | Enlace |
|---|---|
| 📊 Dashboard Looker Studio (público) | https://datastudio.google.com/reporting/4775a616-1daf-40b6-b00a-12e7ab585805 |
| 📄 Informe técnico (PDF, ≤ 8 págs.) | [docs/informe/informe_tecnico.pdf](docs/informe/informe_tecnico.pdf) |
| 🎥 Video demostrativo | No aplica: modalidad presencial (presentación en vivo el 2 de diciembre de 2026) |
| 🛠️ Guía de despliegue paso a paso | [docs/GUIA_DESPLIEGUE.md](docs/GUIA_DESPLIEGUE.md) |
| 🎬 Guion de la demostración (10 min) | [docs/GUION_DEMO.md](docs/GUION_DEMO.md) |
| 🧱 README original de la infraestructura | [README_INFRAESTRUCTURA.md](README_INFRAESTRUCTURA.md) |

---

## 1. Problema y API

En Chile, la contaminación por material particulado fino (PM2.5) es crítica en las ciudades del centro-sur, donde se usa leña para calefaccionar. En el norte, la radiación UV alcanza niveles extremos en verano. El prototipo integra ambos riesgos ambientales en un mismo flujo de datos para **14 ciudades, de Arica a Coyhaique**, y entrega dos indicadores comparables entre ciudades.

**API:** [Open-Meteo Air Quality](https://open-meteo.com/en/docs/air-quality-api), basada en el modelo CAMS de Copernicus. Es pública, no requiere API key y entrega series horarias de `pm2_5`, `pm10` y `uv_index` por coordenada. Es distinta de la API USGS que se usó en clases y en el Ejercicio 4.

## 2. Arquitectura

```
Open-Meteo API ──HTTP──► productor_calidad_aire.py (anfitrión EC2, venv Python 3)
                              │  1 evento JSON por (ciudad, hora), clave = ciudad_id
                              ▼
                     Kafka · tópico calidad_aire_cl (3 particiones)   [contenedor kafka]
                              │
                              ▼
   Spark Structured Streaming · captura_streaming.py                 [contenedor spark-master]
     from_json + esquema explícito, validación, metadatos Kafka (partición/offset)
                              │  JSON por línea, particionado por ciudad + checkpoint
                              ▼
   Volumen persistente  ./proyecto/datos  ⇄  /data/proyecto            [EC2 ⇄ Docker]
                              │
                              ▼
   Spark batch · indicadores.py: limpieza, deduplicación (versión más reciente),
     I1 excedencia PM2.5 · I2 exposición UV  ──►  resultados/*.json
                              │
                              ▼
   publicar_sheets.py ──HTTPS POST──► Apps Script (receptor) ──► Google Sheets ──► Looker Studio
```

## 3. Indicadores (calculados en Spark, no en Sheets ni Looker)

| # | Indicador | Cálculo en Spark (`proyecto/spark/indicadores.py`) |
|---|---|---|
| I1 | **Excedencia diaria de PM2.5** | Promedio de 24 h por ciudad y día, considerando solo días con ≥ 18 h válidas. Se cuentan los días sobre la **guía OMS 2021 (15 µg/m³)** y sobre la **norma chilena (50 µg/m³)**, y se calculan el % de días sobre la guía OMS, el promedio del período y el nivel de episodio máximo. |
| I2 | **Exposición a radiación UV muy alta** | Horas por día con **UV ≥ 8** (“muy alto”, OMS) y **UV ≥ 11** (“extremo”). Se calculan el promedio diario de horas ≥ 8, el % de horas diurnas con UV ≥ 8, el UV máximo y su categoría OMS. |

**Tratamiento de inconsistencias:** se descartan los mensajes no parseables o sin claves. Los valores fuera de rango físico se anulan y se contabilizan. Los duplicados se eliminan con `row_number()` por `id_medicion`, conservando la captura más reciente, porque el modelo CAMS revisa sus valores. El resumen de cada corte queda en `resultados/resumen_corte`.

## 4. Estructura del repositorio

```
docker-compose.yml               ← infraestructura del curso + volúmenes del proyecto en spark-master
proyecto/
├── productor/productor_calidad_aire.py   API → Kafka
├── spark/captura_streaming.py            Kafka → JSON (Structured Streaming)
├── spark/indicadores.py                  JSON → 2 indicadores → JSON (batch)
├── publicacion/publicar_sheets.py        JSON → Google Sheets (+ CSV + verificación)
├── publicacion/apps_script_receptor.gs   receptor web en la hoja (sin claves de Google Cloud)
├── scripts/                              00…07 paso a paso + pipeline_automatico.sh
├── ejemplos_json/                        JSON reales producidos por Spark (copiados por 05_indicadores.sh)
├── datos/                                volumen persistente (no versionado)
├── requirements.txt
└── .env.local.example                    plantilla de credenciales (el real no se versiona)
docs/informe/informe_tecnico.pdf
```

## 5. Ejecución rápida (en la instancia EC2)

```bash
git clone https://github.com/<USUARIO>/Hadoop.git && cd Hadoop
./proyecto/scripts/00_preparar_ec2.sh        # una vez: Docker, swap, venv (luego re-login SSH)
./proyecto/scripts/01_levantar_infra.sh      # HDFS + ZooKeeper + Kafka + Spark
./proyecto/scripts/02_crear_topico.sh        # tópico calidad_aire_cl (3 particiones)

# Terminal 1: captura continua (Ctrl+C para detener)
./proyecto/scripts/03_captura_spark.sh
# Terminal 2: productor (1 ciclo = 14 ciudades × ~200 horas)
./proyecto/scripts/04_productor.sh

./proyecto/scripts/05_indicadores.sh         # Spark calcula I1 e I2 → JSON
./proyecto/scripts/06_publicar_sheets.sh --verificar   # JSON → Sheets y comparación
./proyecto/scripts/07_verificar.sh           # evidencias: offsets, JSON, checkpoint, persistencia
```

**Automatización completa** (API → … → Sheets, sin pasos manuales):

```bash
./proyecto/scripts/pipeline_automatico.sh
# opcional, cada 30 min con cron:
# */30 * * * * /home/ubuntu/Hadoop/proyecto/scripts/pipeline_automatico.sh >> /home/ubuntu/pipeline.log 2>&1
```

## 6. Ubicación de los JSON (persistencia)

| Contenido | Dentro de Docker (`spark-master`) | En el anfitrión EC2 |
|---|---|---|
| Eventos capturados | `/data/proyecto/eventos/ciudad_id=*/part-*.json` | `proyecto/datos/eventos/` |
| Checkpoint streaming | `/data/proyecto/checkpoints/captura/` | `proyecto/datos/checkpoints/` |
| Indicadores | `/data/proyecto/resultados/{indicador_pm25_ciudad, indicador_uv_ciudad, serie_diaria, resumen_corte}/part-*.json` | `proyecto/datos/resultados/` |
| CSV para importación manual | n/a | `proyecto/datos/exportados/*.csv` |

`/data/proyecto` es un *bind mount* de `./proyecto/datos`. Los archivos sobreviven a Ctrl+C, a `docker compose restart` y a `docker compose down`/`up`. Para extraerlos a otro equipo: `scp -i clave.pem -r ubuntu@<IP>:~/Hadoop/proyecto/datos/resultados .`

## 7. Resultados del corte en AWS (1 de diciembre de 2026)

Se procesaron 2.688 eventos (14 ciudades × 192 horas, del 24/11 al 01/12) sin registros inválidos.
- **I1 (PM2.5):** Santiago y Calama superaron la guía OMS (15 µg/m³) el 100 % de los días evaluados, Rancagua el 28,6 % y La Serena el 14,3 %. Ninguna ciudad superó la norma chilena (50 µg/m³). Santiago registró el máximo diario: 32,68 µg/m³.
- **I2 (UV):** 11 de 14 ciudades alcanzaron la categoría OMS «extremo». Calama promedió 6 horas diarias con UV ≥ 8 y alcanzó un máximo de 18,65.
- Verificación automática Spark (JSON) vs Google Sheets: **OK – valores idénticos**.

## 8. Seguridad

No se versionan credenciales: `.env.local` (URL y clave del Apps Script), cuentas de servicio y `*.pem` están en `.gitignore`. Las contraseñas de `hadoop-hive.env` son los valores docentes del repositorio original. El Security Group de EC2 solo abre el puerto 22, y opcionalmente 8080/3030 para la IP propia.

## 9. Limitaciones

Los datos de Open-Meteo son estimaciones del modelo CAMS (resolución aproximada de 40 km), no mediciones de estaciones del SINCA. Kafka funciona con un solo broker y factor de replicación 1. El dashboard se actualiza por corte: no es monitoreo en tiempo real. Más detalle en el informe.
