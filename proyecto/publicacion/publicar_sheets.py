#!/usr/bin/env python3
"""
Transferencia automatizada: JSON de Spark (EC2/Docker) -> Google Sheets.

Lee los archivos part-*.json generados por spark/indicadores.py en el volumen
persistente del anfitrion, exporta copias CSV (respaldo para importacion
manual) y reemplaza el contenido de las pestanas de una hoja de calculo de
Google mediante la Google Sheets API (cuenta de servicio). Ademas agrega una
fila por corte a la pestana Historial_Cortes, lo que permite observar en
Looker Studio que el dashboard se actualiza con cada ejecucion.

No calcula indicadores: solo traslada los valores producidos por Spark.

Dos modos de envio (se elige automaticamente):
    A) Apps Script (recomendado si Google bloquea las claves de cuenta de servicio):
       APPS_SCRIPT_URL y APPS_SCRIPT_CLAVE -> POST HTTPS a apps_script_receptor.gs
    B) Google Sheets API con cuenta de servicio (gspread):
       SHEETS_ID y GOOGLE_APPLICATION_CREDENTIALS

Uso:
    python publicar_sheets.py                    # CSV + Sheets
    python publicar_sheets.py --solo-csv         # solo CSV (transferencia manual)
    python publicar_sheets.py --verificar        # publica y compara Sheets vs JSON

Variables de entorno:
    DATA_DIR_HOST                   carpeta de datos (default: ../datos)
    SHEETS_ID                       ID de la hoja (parte de la URL entre /d/ y /edit)
    GOOGLE_APPLICATION_CREDENTIALS  JSON de la cuenta de servicio (NUNCA subir al repo)
    APPS_SCRIPT_URL                 URL /exec de la aplicacion web Apps Script
    APPS_SCRIPT_CLAVE               clave compartida definida en el Apps Script
"""
import argparse
import csv
import glob
import json
import os
import sys

AQUI = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.getenv("DATA_DIR_HOST", os.path.normpath(os.path.join(AQUI, "..", "datos")))
CREDENCIALES = os.getenv("GOOGLE_APPLICATION_CREDENTIALS",
                         os.path.expanduser("~/.config/bigdata/service_account.json"))

# carpeta de resultados Spark -> (pestana de Sheets, columnas en orden)
TABLAS = {
    "indicador_pm25_ciudad": ("Indicador_PM25", [
        "ciudad_id", "ciudad", "region", "latitud", "desde", "hasta", "dias_evaluados",
        "dias_sobre_guia_oms", "dias_sobre_norma_cl", "pct_dias_sobre_guia_oms",
        "pm25_promedio_periodo", "pm25_max_diario", "nivel_episodio_max", "fecha_corte"]),
    "indicador_uv_ciudad": ("Indicador_UV", [
        "ciudad_id", "ciudad", "region", "latitud", "dias_evaluados",
        "horas_uv_muy_alto_prom_dia", "horas_uv_muy_alto_total", "horas_uv_extremo_total",
        "horas_diurnas_total", "pct_horas_diurnas_uv_muy_alto", "uv_max_periodo",
        "categoria_oms_uv_max", "fecha_corte"]),
    "serie_diaria": ("Serie_Diaria", [
        "ciudad_id", "ciudad", "region", "latitud", "fecha", "incluye_pronostico",
        "horas_pm25", "pm25_24h", "pm25_max_horario", "pm10_24h", "dia_valido_pm25",
        "supera_guia_oms", "supera_norma_cl", "horas_uv", "uv_max", "horas_uv_muy_alto",
        "horas_uv_extremo", "horas_diurnas", "fecha_corte"]),
    "resumen_corte": ("Resumen_Corte", [
        "fecha_corte", "registros_leidos", "registros_validos", "registros_invalidos",
        "duplicados_eliminados", "mediciones_unicas", "valores_fuera_rango_anulados",
        "ciudades", "capturas", "hora_min", "hora_max"]),
}


def leer_resultado(carpeta):
    """Lee todos los part-*.json (JSON por linea) de una carpeta de salida Spark."""
    ruta = os.path.join(DATA_DIR, "resultados", carpeta)
    archivos = sorted(glob.glob(os.path.join(ruta, "part-*.json")))
    if not archivos:
        raise FileNotFoundError(f"No hay part-*.json en {ruta}. Ejecute primero indicadores.py")
    filas = []
    for a in archivos:
        with open(a, encoding="utf-8") as f:
            filas.extend(json.loads(l) for l in f if l.strip())
    return filas, archivos


def a_matriz(filas, columnas):
    return [columnas] + [[f.get(c, "") if f.get(c) is not None else "" for c in columnas] for f in filas]


def exportar_csv(nombre, matriz):
    destino = os.path.join(DATA_DIR, "exportados")
    os.makedirs(destino, exist_ok=True)
    ruta = os.path.join(destino, nombre + ".csv")
    with open(ruta, "w", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows(matriz)
    return ruta


def abrir_hoja(sheets_id):
    import gspread  # import tardio: --solo-csv no requiere gspread
    if not os.path.isfile(CREDENCIALES):
        sys.exit(f"[ERROR] No existe el archivo de credenciales: {CREDENCIALES}")
    gc = gspread.service_account(filename=CREDENCIALES)
    return gc.open_by_key(sheets_id)


def pestana(hoja, titulo, filas, cols):
    import gspread
    try:
        return hoja.worksheet(titulo)
    except gspread.WorksheetNotFound:
        return hoja.add_worksheet(title=titulo, rows=max(filas, 100), cols=max(cols, 20))


def publicar(hoja, titulo, matriz):
    ws = pestana(hoja, titulo, len(matriz) + 10, len(matriz[0]) + 2)
    ws.clear()
    # USER_ENTERED: numeros JSON quedan como numeros y "YYYY-MM-DD" como fecha.
    ws.update(range_name="A1", values=matriz, value_input_option="USER_ENTERED")
    return ws


def verificar(hoja, datos):
    """Relee Sheets y compara los indicadores con los JSON de Spark."""
    print("\n=== VERIFICACION Spark(JSON) vs Google Sheets ===")
    errores = 0
    campos = {"Indicador_PM25": ["dias_sobre_guia_oms", "pct_dias_sobre_guia_oms", "pm25_promedio_periodo"],
              "Indicador_UV": ["horas_uv_muy_alto_prom_dia", "uv_max_periodo"]}
    for carpeta, (titulo, _) in TABLAS.items():
        if titulo not in campos:
            continue
        en_sheets = {r["ciudad_id"]: r for r in hoja.worksheet(titulo).get_all_records(
            value_render_option="UNFORMATTED_VALUE")}
        for fila in datos[carpeta]:
            s = en_sheets.get(fila["ciudad_id"], {})
            for c in campos[titulo]:
                ok = s.get(c) != "" and abs(float(s.get(c, "nan")) - float(fila[c])) < 1e-6
                errores += 0 if ok else 1
                if not ok:
                    print(f"  DIFERENCIA {titulo}/{fila['ciudad_id']}/{c}: json={fila[c]} sheets={s.get(c)}")
        print(f"  {titulo}: {len(datos[carpeta])} ciudades comparadas")
    print("  RESULTADO:", "OK - valores identicos" if errores == 0 else f"{errores} diferencias")
    return errores


def publicar_apps_script(url, clave, matrices):
    """Envia todas las tablas en un POST a la aplicacion web Apps Script."""
    import requests
    cuerpo = {"clave": clave, "tablas": matrices, "historial": matrices["Resumen_Corte"]}
    r = requests.post(url, json=cuerpo, timeout=120)   # Apps Script responde via redireccion 302
    r.raise_for_status()
    try:
        resp = r.json()
    except ValueError:
        sys.exit("[ERROR] Apps Script no devolvio JSON. Revise que la implementacion sea "
                 "'Aplicacion web' con acceso 'Cualquier usuario' y que la URL termine en /exec.\n"
                 + r.text[:300])
    if not resp.get("ok"):
        sys.exit(f"[ERROR] Apps Script rechazo el envio: {resp.get('error')}")
    for titulo, matriz in matrices.items():
        print(f"  Sheets <- {titulo}: {len(matriz) - 1} filas")
    print("  Sheets <- Historial_Cortes: +1 fila")
    print(f"[publicar] listo: {resp.get('url', '')}")
    return resp["tablas"]


def verificar_releidas(releidas, datos):
    """Compara lo que Apps Script releyo de la hoja con los JSON de Spark."""
    class _Hoja:
        def worksheet(self, titulo):
            filas = releidas.get(titulo, [[]])
            enc = filas[0]
            registros = [dict(zip(enc, f)) for f in filas[1:]]
            return type("WS", (), {"get_all_records": lambda self, **k: registros})()
    return verificar(_Hoja(), datos)


def main():
    p = argparse.ArgumentParser(description="Publica los resultados JSON de Spark en Google Sheets")
    p.add_argument("--sheets-id", default=os.getenv("SHEETS_ID"))
    p.add_argument("--solo-csv", action="store_true", help="solo exporta CSV para importacion manual")
    p.add_argument("--verificar", action="store_true", help="relee Sheets y compara con los JSON")
    args = p.parse_args()

    print(f"[publicar] carpeta de datos: {DATA_DIR}")
    datos, matrices = {}, {}
    for carpeta, (titulo, cols) in TABLAS.items():
        filas, archivos = leer_resultado(carpeta)
        datos[carpeta] = filas
        matrices[titulo] = a_matriz(filas, cols)
        ruta_csv = exportar_csv(titulo, matrices[titulo])
        print(f"  {carpeta:<24} {len(filas):>4} filas <- {os.path.basename(archivos[0])} | CSV: {ruta_csv}")

    if args.solo_csv:
        print("[publicar] modo --solo-csv: importe los CSV manualmente en Google Sheets.")
        return 0

    url_as = os.getenv("APPS_SCRIPT_URL")
    if url_as:
        print("[publicar] modo Apps Script")
        releidas = publicar_apps_script(url_as, os.getenv("APPS_SCRIPT_CLAVE", ""), matrices)
        if args.verificar:
            return 1 if verificar_releidas(releidas, datos) else 0
        return 0

    if not args.sheets_id:
        sys.exit("[ERROR] Defina APPS_SCRIPT_URL (o SHEETS_ID) en proyecto/.env.local, o use --solo-csv")

    hoja = abrir_hoja(args.sheets_id)
    for titulo, matriz in matrices.items():
        publicar(hoja, titulo, matriz)
        print(f"  Sheets <- {titulo}: {len(matriz) - 1} filas")

    # Historial: una fila por ejecucion (evidencia de actualizacion automatica)
    resumen = matrices["Resumen_Corte"]
    hist = pestana(hoja, "Historial_Cortes", 1000, len(resumen[0]) + 2)
    if not hist.get_values("A1:A1"):
        hist.update(range_name="A1", values=[resumen[0]], value_input_option="USER_ENTERED")
    hist.append_rows(resumen[1:], value_input_option="USER_ENTERED")
    print("  Sheets <- Historial_Cortes: +1 fila")
    print(f"[publicar] listo: https://docs.google.com/spreadsheets/d/{args.sheets_id}")

    if args.verificar:
        return 1 if verificar(hoja, datos) else 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
