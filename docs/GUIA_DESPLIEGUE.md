# Guía de despliegue paso a paso

Tiempo estimado: unos 90 minutos la primera vez. Los comandos se ejecutan en la instancia EC2, salvo que se indique otra cosa.

---

## Paso 1 — Fork y repositorio

1. En GitHub, abre https://github.com/juliopez/Hadoop y presiona **Fork**. El fork debe quedar **público**.
2. Sube los archivos del proyecto a tu fork. Puedes hacerlo desde tu PC o directamente en EC2:
   ```bash
   git clone https://github.com/<TU_USUARIO>/Hadoop.git && cd Hadoop
   # copiar aquí el contenido entregado (proyecto/, docs/, README.md, docker-compose.yml, .gitignore)
   git add . && git commit -m "Proyecto final: Open-Meteo → Kafka → Spark → Sheets" && git push
   ```

## Paso 2 — Crear la instancia AWS EC2

| Parámetro | Valor recomendado | Motivo |
|---|---|---|
| AMI | Ubuntu Server 24.04 LTS (o 22.04) | Docker y Python 3 disponibles por `apt` |
| Tipo | **t3.large** (2 vCPU, 8 GiB). Si alcanza el presupuesto, t3.xlarge | Kafka (fast-data-dev), Spark y HDFS juntos necesitan entre 5 y 6 GiB. Una t3.small no alcanza |
| Disco | 30 GiB gp3 | Imágenes Docker (~8 GiB), caché Maven y datos |
| Security Group | SSH 22 solo desde **Mi IP**. Opcional: 8080 (Spark UI) y 3030 (Kafka UI) solo desde Mi IP | Kafka 9092 no se expone: el productor corre en la misma instancia |
| Par de claves | `bigdata.pem` (**no subirlo al repo**) | |

Para conectarte: `ssh -i bigdata.pem ubuntu@<IP_PUBLICA>`

## Paso 3 — Preparar e iniciar la infraestructura

```bash
git clone https://github.com/<TU_USUARIO>/Hadoop.git && cd Hadoop
chmod +x proyecto/scripts/*.sh
./proyecto/scripts/00_preparar_ec2.sh
exit                                   # vuelve a entrar por SSH (grupo docker)
cd Hadoop
./proyecto/scripts/01_levantar_infra.sh
./proyecto/scripts/02_crear_topico.sh
```

Resultado esperado: los contenedores `namenode`, `datanode`, `zookeeper`, `kafka`, `spark-master` y `spark-worker` están *Up*, y el tópico `calidad_aire_cl` tiene 3 particiones.

## Paso 4 — Ingesta y procesamiento

**Terminal 1**: captura continua. La primera vez descarga el conector Kafka desde Maven, lo que toma 1 o 2 minutos.
```bash
./proyecto/scripts/03_captura_spark.sh
```
**Terminal 2**: productor.
```bash
./proyecto/scripts/04_productor.sh                  # 1 ciclo ≈ 2.700 eventos
./proyecto/scripts/04_productor.sh --ciclos 2 --intervalo 60   # opcional: muestra micro-lotes nuevos
```
En la terminal 1 deberías ver avanzar los micro-lotes. Luego deténla con **Ctrl+C** y calcula los indicadores:
```bash
./proyecto/scripts/05_indicadores.sh
./proyecto/scripts/07_verificar.sh
```

## Paso 5 — Google Sheets

### Opción A (usada en este proyecto): receptor Google Apps Script
Google bloquea por defecto la creación de claves de cuentas de servicio en proyectos nuevos (política `iam.disableServiceAccountKeyCreation`). Por eso la transferencia automatizada usa una aplicación web de Apps Script:
1. Crea la hoja `CalidadAire_Kafka_Spark` y abre **Extensiones → Apps Script**.
2. Pega `proyecto/publicacion/apps_script_receptor.gs`, cambia `CLAVE` por un texto secreto propio y guarda.
3. Ve a **Implementar → Nueva implementación → Aplicación web**, con *Ejecutar como: Yo* y *Quién tiene acceso: Cualquier usuario*. Autoriza y copia la URL `/exec`.
4. En EC2: `cp proyecto/.env.local.example proyecto/.env.local` y completa `APPS_SCRIPT_URL` y `APPS_SCRIPT_CLAVE`.
5. Ejecuta `./proyecto/scripts/06_publicar_sheets.sh --verificar`.

### Opción B: cuenta de servicio (si tu proyecto de Google Cloud lo permite)

1. Entra a https://console.cloud.google.com/, crea un proyecto llamado `bigdata-udla`.
2. Ve a **APIs y servicios → Biblioteca** y habilita **Google Sheets API** y **Google Drive API**.
3. Ve a **IAM → Cuentas de servicio → Crear**, con el nombre `publicador-sheets`. En **Claves → Agregar clave → JSON** se descarga el archivo.
4. Crea una hoja en Google Sheets llamada `CalidadAire_Kafka_Spark`. **Compártela como Editor** con el correo de la cuenta de servicio, que tiene la forma `publicador-sheets@...iam.gserviceaccount.com`.
5. Copia la clave a EC2 **fuera del repo**, ejecutando esto desde tu PC:
   ```bash
   scp -i bigdata.pem clave.json ubuntu@<IP>:/home/ubuntu/
   ```
   y luego en EC2:
   ```bash
   mkdir -p ~/.config/bigdata && mv ~/clave.json ~/.config/bigdata/service_account.json
   chmod 600 ~/.config/bigdata/service_account.json
   cp proyecto/.env.local.example proyecto/.env.local
   nano proyecto/.env.local          # pega el SHEETS_ID (está en la URL de la hoja)
   ```
6. Publica y verifica:
   ```bash
   ./proyecto/scripts/06_publicar_sheets.sh --verificar
   ```
   La hoja tendrá las pestañas `Indicador_PM25`, `Indicador_UV`, `Serie_Diaria`, `Resumen_Corte` e `Historial_Cortes`.

**Alternativa manual (nivel 3 de la rúbrica):** ejecuta `./proyecto/scripts/06_publicar_sheets.sh --solo-csv` y descarga `proyecto/datos/exportados/*.csv` con `scp`. Después impórtalos en Sheets con *Archivo → Importar → Insertar hoja nueva*.

## Paso 6 — Dashboard en Looker Studio

1. Abre https://lookerstudio.google.com/ y crea un **informe en blanco**. Agrega como fuente de datos **Google Sheets → CalidadAire_Kafka_Spark → Indicador_PM25**. Agrega también las pestañas `Indicador_UV`, `Serie_Diaria` y `Resumen_Corte` como fuentes adicionales.
2. Revisa los tipos de campo. Los campos `pct_…`, `pm25_…`, `horas_…` y `uv_…` deben ser **Número** con agregación *Promedio* o *Ninguna*, nunca *Suma* de porcentajes. El campo `fecha` debe ser **Fecha**.
3. Las visualizaciones sugeridas son 3:
   - **V1. Barras horizontales (Indicador_PM25):** dimensión `ciudad`, métrica `pct_dias_sobre_guia_oms`, orden por `latitud`. Agrega una tabla con `dias_sobre_norma_cl` y `nivel_episodio_max`.
   - **V2. Barras (Indicador_UV):** dimensión `ciudad`, métrica `horas_uv_muy_alto_prom_dia`, con una segunda métrica `uv_max_periodo` y la categoría como color o tabla.
   - **V3. Serie temporal (Serie_Diaria):** dimensión `fecha`, desglose `ciudad`, métrica `pm25_24h`. Agrega un control de filtro por `ciudad` y una línea de referencia en 15 (guía OMS).
   - Encabezado: tarjetas con `mediciones_unicas` y `fecha_corte` (de Resumen_Corte), junto con este texto: *«Fuente: Open-Meteo (CAMS). Procesamiento: Kafka + Spark en AWS EC2. Corte por lotes; no es monitoreo en tiempo real.»*
4. Ve a **Compartir → Administrar acceso → Cualquier persona con el enlace puede ver**. Verifica el enlace en una ventana de incógnito y pégalo en el README.

## Paso 7 — Demostrar la automatización

```bash
./proyecto/scripts/pipeline_automatico.sh
```
Luego, en Looker Studio, usa el menú ⋮ → **Actualizar datos**. Cambiarán `fecha_corte` y la pestaña `Historial_Cortes`, que suma una fila por ejecución.

## Paso 8 — Antes de entregar

- [ ] `proyecto/ejemplos_json/` contiene JSON **reales** (los copia `05_indicadores.sh`) y están versionados (`git add proyecto/ejemplos_json`).
- [ ] `docs/informe/informe_tecnico.pdf` tiene completada la tabla de validación con tus cifras.
- [ ] El README tiene los integrantes y los enlaces públicos a Looker (y al video, si la modalidad es online).
- [ ] Ejecutaste `git status` y no aparecen `.env.local`, `.pem` ni `service_account.json`.
- [ ] Apagaste la instancia EC2 después de la demostración para no consumir crédito.

---

## Solución de problemas

| Síntoma | Causa probable | Solución |
|---|---|---|
| `NoBrokersAvailable` en el productor | Kafka aún está iniciando | Espera 1 o 2 minutos y repite el paso 01, que espera a Kafka |
| El productor se queda colgado al enviar | El host no alcanza `172.27.1.16:9092` | Ejecuta `docker exec kafka bash -lc 'kafka-topics --bootstrap-server localhost:9092 --list'` y revisa que estés en la misma instancia |
| `Failed to find data source: kafka` | Falta `--packages` o la instancia no tiene salida a Maven | Usa `03_captura_spark.sh`, que ya lo incluye. La caché queda en el volumen `spark_ivy` |
| La captura no escribe nada | El checkpoint ya consumió todos los offsets | Publica más eventos (04) o usa un tópico nuevo con `KAFKA_TOPIC=...` |
| Exited (137) / OOM | Falta memoria | Usa una t3.large o superior, mantén el swap del paso 00 y no levantes `COMPLETO=1` |
| `PERMISSION_DENIED` en Sheets | La hoja no está compartida con la cuenta de servicio | Compártela como Editor con el correo `…iam.gserviceaccount.com` |
| No puedes borrar `proyecto/datos/*` | El contenedor escribe los archivos como root | `sudo rm -rf proyecto/datos/eventos …` (pierdes los datos) |
