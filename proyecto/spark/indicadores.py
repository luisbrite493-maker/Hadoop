# -*- coding: utf-8 -*-
"""
Etapa 2 (Spark batch): JSON de eventos -> limpieza -> indicadores -> JSON.

Lee los eventos persistidos por captura_streaming.py, trata inconsistencias,
elimina duplicados conservando la version mas reciente de cada medicion y
calcula dos indicadores por ciudad:

  I1. Excedencia diaria de PM2.5
      Promedio de 24 h de PM2.5 por ciudad y dia (con >= 18 h validas, 75 %),
      dias sobre la guia OMS 2021 (15 ug/m3) y sobre la norma primaria
      chilena (50 ug/m3, DS 12/2011), % de dias sobre guia OMS y nivel de
      episodio maximo.

  I2. Exposicion a radiacion UV muy alta
      Horas por dia con indice UV >= 8 (categoria OMS "muy alto"),
      horas >= 11 ("extremo"), UV maximo y % de horas diurnas (UV > 0)
      con UV >= 8.

Los indicadores consideran solo dias sin horas de pronostico (periodo
observado/analizado). La serie diaria incluye todos los dias con una marca
`incluye_pronostico`.

Salida (un archivo part-*.json por carpeta, JSON por linea):
  DATA_DIR/resultados/indicador_pm25_ciudad/
  DATA_DIR/resultados/indicador_uv_ciudad/
  DATA_DIR/resultados/serie_diaria/
  DATA_DIR/resultados/resumen_corte/

Ejecutar:
  /spark/bin/spark-submit --master "local[2]" /opt/proyecto/spark/indicadores.py
Compatible con Spark 2.4.0 y Python 2.7 / 3.x.
"""
from __future__ import print_function

import os
import sys
from datetime import datetime

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

DATA_DIR = os.getenv("DATA_DIR", "/data/proyecto")
ORIGEN = DATA_DIR + "/eventos"
DESTINO = DATA_DIR + "/resultados"

GUIA_OMS_PM25 = 15.0      # ug/m3, 24 h (OMS 2021)
NORMA_CL_PM25 = 50.0      # ug/m3, 24 h (DS 12/2011, norma primaria Chile)
UV_MUY_ALTO = 8.0         # categoria OMS "muy alto" (8-10)
UV_EXTREMO = 11.0         # categoria OMS "extremo" (11+)
MIN_HORAS_DIA = 18        # 75 % de completitud para validar un promedio diario


def escribir(df, nombre):
    ruta = "file://" + DESTINO + "/" + nombre
    df.coalesce(1).write.mode("overwrite").json(ruta)
    print("[indicadores] escrito: %s" % ruta)


def main():
    spark = (SparkSession.builder
             .appName("CalidadAire_Indicadores")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    if not os.path.isdir(ORIGEN):
        print("[indicadores] ERROR: no existe %s. Ejecute primero la captura." % ORIGEN)
        sys.exit(1)

    crudos = spark.read.json("file://" + ORIGEN)
    # Un unico sello de tiempo para todas las salidas del mismo corte (UTC).
    fecha_corte = F.lit(datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S") + " UTC")

    # ------------------------------------------------------------------
    # 1. Limpieza y tratamiento de inconsistencias
    # ------------------------------------------------------------------
    n_leidos = crudos.count()
    fuera_rango = crudos.agg(
        F.sum(F.when((F.col("pm2_5") < 0) | (F.col("pm2_5") > 1000), 1).otherwise(0)).alias("pm25"),
        F.sum(F.when((F.col("pm10") < 0) | (F.col("pm10") > 2000), 1).otherwise(0)).alias("pm10"),
        F.sum(F.when((F.col("uv_index") < 0) | (F.col("uv_index") > 20), 1).otherwise(0)).alias("uv"),
    ).collect()[0]
    n_fuera_rango = int((fuera_rango["pm25"] or 0) + (fuera_rango["pm10"] or 0) + (fuera_rango["uv"] or 0))

    tipados = (crudos
               .withColumn("pm2_5", F.col("pm2_5").cast("double"))
               .withColumn("pm10", F.col("pm10").cast("double"))
               .withColumn("uv_index", F.col("uv_index").cast("double"))
               # valores fisicamente imposibles -> nulo (se excluyen del calculo, no de la fila)
               .withColumn("pm2_5", F.when((F.col("pm2_5") >= 0) & (F.col("pm2_5") <= 1000), F.col("pm2_5")))
               .withColumn("pm10", F.when((F.col("pm10") >= 0) & (F.col("pm10") <= 2000), F.col("pm10")))
               .withColumn("uv_index", F.when((F.col("uv_index") >= 0) & (F.col("uv_index") <= 20), F.col("uv_index"))))

    validos = tipados.filter(F.col("id_medicion").isNotNull()
                             & F.col("hora_local").rlike(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$"))
    n_validos = validos.count()
    n_capturas = validos.select("id_captura").distinct().count()

    # Deduplicacion: la misma (ciudad, hora) llega en cada ciclo de captura y el
    # modelo CAMS puede revisar sus valores. Se conserva la version mas reciente.
    ventana = Window.partitionBy("id_medicion").orderBy(F.col("fecha_captura").desc(),
                                                        F.col("kafka_offset").desc())
    unicos = (validos.withColumn("_rn", F.row_number().over(ventana))
              .filter(F.col("_rn") == 1).drop("_rn")
              .withColumn("fecha", F.substring("hora_local", 1, 10)))
    unicos.cache()
    n_unicos = unicos.count()

    # ------------------------------------------------------------------
    # 2. Serie diaria por ciudad (base de ambos indicadores)
    # ------------------------------------------------------------------
    diario = (unicos.groupBy("ciudad_id", "fecha")
              .agg(F.first("ciudad").alias("ciudad"),
                   F.first("region").alias("region"),
                   F.first("latitud").alias("latitud"),
                   F.max(F.coalesce(F.col("es_pronostico").cast("int"), F.lit(0))).alias("_prono"),
                   F.count("pm2_5").alias("horas_pm25"),
                   F.avg("pm2_5").alias("pm25_24h"),
                   F.max("pm2_5").alias("pm25_max_horario"),
                   F.avg("pm10").alias("pm10_24h"),
                   F.count("uv_index").alias("horas_uv"),
                   F.max("uv_index").alias("uv_max"),
                   F.sum(F.when(F.col("uv_index") >= UV_MUY_ALTO, 1).otherwise(0)).alias("horas_uv_muy_alto"),
                   F.sum(F.when(F.col("uv_index") >= UV_EXTREMO, 1).otherwise(0)).alias("horas_uv_extremo"),
                   F.sum(F.when(F.col("uv_index") > 0, 1).otherwise(0)).alias("horas_diurnas"))
              .withColumn("incluye_pronostico", F.col("_prono") == 1).drop("_prono")
              .withColumn("dia_valido_pm25", F.col("horas_pm25") >= MIN_HORAS_DIA)
              .withColumn("dia_valido_uv", F.col("horas_uv") >= MIN_HORAS_DIA)
              .withColumn("supera_guia_oms", F.col("dia_valido_pm25") & (F.col("pm25_24h") > GUIA_OMS_PM25))
              .withColumn("supera_norma_cl", F.col("dia_valido_pm25") & (F.col("pm25_24h") > NORMA_CL_PM25)))
    diario.cache()

    periodo = diario.filter(~F.col("incluye_pronostico"))

    # ------------------------------------------------------------------
    # 3. Indicador 1: excedencia diaria de PM2.5
    # ------------------------------------------------------------------
    p = periodo.filter(F.col("dia_valido_pm25"))
    ind_pm25 = (p.groupBy("ciudad_id")
                .agg(F.first("ciudad").alias("ciudad"),
                     F.first("region").alias("region"),
                     F.first("latitud").alias("latitud"),
                     F.min("fecha").alias("desde"),
                     F.max("fecha").alias("hasta"),
                     F.count("fecha").alias("dias_evaluados"),
                     F.sum(F.col("supera_guia_oms").cast("int")).alias("dias_sobre_guia_oms"),
                     F.sum(F.col("supera_norma_cl").cast("int")).alias("dias_sobre_norma_cl"),
                     F.avg("pm25_24h").alias("pm25_promedio_periodo"),
                     F.max("pm25_24h").alias("pm25_max_diario"))
                .withColumn("pct_dias_sobre_guia_oms",
                            F.round(100.0 * F.col("dias_sobre_guia_oms") / F.col("dias_evaluados"), 1))
                .withColumn("pm25_promedio_periodo", F.round("pm25_promedio_periodo", 2))
                .withColumn("pm25_max_diario", F.round("pm25_max_diario", 2))
                # Niveles de episodio critico para PM2.5 en Chile (promedio 24 h)
                .withColumn("nivel_episodio_max",
                            F.when(F.col("pm25_max_diario") >= 170, "Emergencia")
                             .when(F.col("pm25_max_diario") >= 110, "Preemergencia")
                             .when(F.col("pm25_max_diario") >= 80, "Alerta")
                             .when(F.col("pm25_max_diario") > 50, "Regular")
                             .otherwise("Bueno"))
                .withColumn("fecha_corte", fecha_corte)
                .orderBy(F.col("latitud").desc()))

    # ------------------------------------------------------------------
    # 4. Indicador 2: exposicion a radiacion UV muy alta
    # ------------------------------------------------------------------
    u = periodo.filter(F.col("dia_valido_uv"))
    ind_uv = (u.groupBy("ciudad_id")
              .agg(F.first("ciudad").alias("ciudad"),
                   F.first("region").alias("region"),
                   F.first("latitud").alias("latitud"),
                   F.count("fecha").alias("dias_evaluados"),
                   F.avg("horas_uv_muy_alto").alias("horas_uv_muy_alto_prom_dia"),
                   F.sum("horas_uv_muy_alto").alias("horas_uv_muy_alto_total"),
                   F.sum("horas_uv_extremo").alias("horas_uv_extremo_total"),
                   F.sum("horas_diurnas").alias("horas_diurnas_total"),
                   F.max("uv_max").alias("uv_max_periodo"))
              .withColumn("pct_horas_diurnas_uv_muy_alto",
                          F.when(F.col("horas_diurnas_total") > 0,
                                 F.round(100.0 * F.col("horas_uv_muy_alto_total")
                                         / F.col("horas_diurnas_total"), 1)).otherwise(0.0))
              .withColumn("horas_uv_muy_alto_prom_dia", F.round("horas_uv_muy_alto_prom_dia", 2))
              .withColumn("uv_max_periodo", F.round("uv_max_periodo", 2))
              .withColumn("categoria_oms_uv_max",
                          F.when(F.col("uv_max_periodo") >= 11, "Extremo")
                           .when(F.col("uv_max_periodo") >= 8, "Muy alto")
                           .when(F.col("uv_max_periodo") >= 6, "Alto")
                           .when(F.col("uv_max_periodo") >= 3, "Moderado")
                           .otherwise("Bajo"))
              .withColumn("fecha_corte", fecha_corte)
              .orderBy(F.col("latitud").desc()))

    serie = (diario
             .select("ciudad_id", "ciudad", "region", "latitud", "fecha", "incluye_pronostico",
                     "horas_pm25", F.round("pm25_24h", 2).alias("pm25_24h"),
                     F.round("pm25_max_horario", 2).alias("pm25_max_horario"),
                     F.round("pm10_24h", 2).alias("pm10_24h"),
                     "dia_valido_pm25", "supera_guia_oms", "supera_norma_cl",
                     "horas_uv", F.round("uv_max", 2).alias("uv_max"),
                     "horas_uv_muy_alto", "horas_uv_extremo", "horas_diurnas")
             .withColumn("fecha_corte", fecha_corte)
             .orderBy("ciudad_id", "fecha"))

    rango = unicos.agg(F.min("hora_local").alias("hora_min"),
                       F.max("hora_local").alias("hora_max"),
                       F.countDistinct("ciudad_id").alias("ciudades")).collect()[0]

    resumen = spark.createDataFrame([(
        int(n_leidos), int(n_validos), int(n_leidos - n_validos),
        int(n_validos - n_unicos), int(n_unicos), n_fuera_rango,
        int(rango["ciudades"] or 0), int(n_capturas),
        rango["hora_min"], rango["hora_max"])],
        ["registros_leidos", "registros_validos", "registros_invalidos",
         "duplicados_eliminados", "mediciones_unicas", "valores_fuera_rango_anulados",
         "ciudades", "capturas",
         "hora_min", "hora_max"]).withColumn("fecha_corte", fecha_corte)

    # ------------------------------------------------------------------
    # 5. Evidencia en consola y escritura JSON
    # ------------------------------------------------------------------
    print("\n=========== RESUMEN DEL CORTE ===========")
    resumen.show(truncate=False)
    print("=========== INDICADOR 1: EXCEDENCIA PM2.5 ===========")
    ind_pm25.select("ciudad", "dias_evaluados", "dias_sobre_guia_oms", "dias_sobre_norma_cl",
                    "pct_dias_sobre_guia_oms", "pm25_promedio_periodo", "pm25_max_diario",
                    "nivel_episodio_max").show(30, truncate=False)
    print("=========== INDICADOR 2: EXPOSICION UV ===========")
    ind_uv.select("ciudad", "dias_evaluados", "horas_uv_muy_alto_prom_dia",
                  "horas_uv_extremo_total", "pct_horas_diurnas_uv_muy_alto",
                  "uv_max_periodo", "categoria_oms_uv_max").show(30, truncate=False)

    escribir(ind_pm25, "indicador_pm25_ciudad")
    escribir(ind_uv, "indicador_uv_ciudad")
    escribir(serie, "serie_diaria")
    escribir(resumen, "resumen_corte")

    spark.stop()


if __name__ == "__main__":
    main()
