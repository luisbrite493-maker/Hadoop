#!/usr/bin/env python3
"""
Productor Kafka - Calidad del aire y radiacion UV en ciudades de Chile.

Consulta la API publica Open-Meteo Air Quality (modelo CAMS, sin API key)
para un conjunto de ciudades chilenas y publica en Kafka un evento JSON por
cada (ciudad, hora) con PM2.5, PM10 e indice UV.

Flujo: API Open-Meteo -> este productor (anfitrion EC2) -> topico Kafka
       -> Spark Structured Streaming (contenedor spark-master)

Uso:
    python productor_calidad_aire.py                 # 1 ciclo de captura
    python productor_calidad_aire.py --ciclos 3 --intervalo 120
    python productor_calidad_aire.py --dry-run       # no publica, imprime 3 eventos

Variables de entorno:
    KAFKA_BOOTSTRAP_HOST  (por defecto localhost:9092)
    KAFKA_TOPIC           (por defecto calidad_aire_cl)
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone

import requests

API_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
VARIABLES = ["pm2_5", "pm10", "uv_index"]
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "calidad_aire_cl")

# Ciudades de norte a sur: contrastan exposicion UV (norte) y
# contaminacion por lena (centro-sur).
CIUDADES = [
    {"id": "arica",        "nombre": "Arica",        "region": "Arica y Parinacota", "lat": -18.4783, "lon": -70.3126},
    {"id": "calama",       "nombre": "Calama",       "region": "Antofagasta",        "lat": -22.4544, "lon": -68.9294},
    {"id": "antofagasta",  "nombre": "Antofagasta",  "region": "Antofagasta",        "lat": -23.6509, "lon": -70.3975},
    {"id": "la_serena",    "nombre": "La Serena",    "region": "Coquimbo",           "lat": -29.9027, "lon": -71.2519},
    {"id": "valparaiso",   "nombre": "Valparaiso",   "region": "Valparaiso",         "lat": -33.0472, "lon": -71.6127},
    {"id": "santiago",     "nombre": "Santiago",     "region": "Metropolitana",      "lat": -33.4489, "lon": -70.6693},
    {"id": "rancagua",     "nombre": "Rancagua",     "region": "O'Higgins",          "lat": -34.1708, "lon": -70.7444},
    {"id": "talca",        "nombre": "Talca",        "region": "Maule",              "lat": -35.4264, "lon": -71.6554},
    {"id": "chillan",      "nombre": "Chillan",      "region": "Nuble",              "lat": -36.6066, "lon": -72.1034},
    {"id": "concepcion",   "nombre": "Concepcion",   "region": "Biobio",             "lat": -36.8270, "lon": -73.0503},
    {"id": "temuco",       "nombre": "Temuco",       "region": "Araucania",          "lat": -38.7359, "lon": -72.5904},
    {"id": "osorno",       "nombre": "Osorno",       "region": "Los Lagos",          "lat": -40.5739, "lon": -73.1335},
    {"id": "puerto_montt", "nombre": "Puerto Montt", "region": "Los Lagos",          "lat": -41.4693, "lon": -72.9424},
    {"id": "coyhaique",    "nombre": "Coyhaique",    "region": "Aysen",              "lat": -45.5752, "lon": -72.0662},
]


def consultar_ciudad(ciudad, past_days, forecast_days, reintentos=3):
    """Consulta la API para una ciudad. Reintenta con espera creciente."""
    params = {
        "latitude": ciudad["lat"],
        "longitude": ciudad["lon"],
        "hourly": ",".join(VARIABLES),
        "timezone": "America/Santiago",
        "past_days": past_days,
        "forecast_days": forecast_days,
    }
    ultimo_error = None
    for intento in range(1, reintentos + 1):
        try:
            r = requests.get(API_URL, params=params, timeout=30)
            r.raise_for_status()
            return r.json()
        except (requests.RequestException, ValueError) as e:
            ultimo_error = e
            espera = 2 * intento
            print(f"  [WARN] {ciudad['id']}: intento {intento} fallido ({e}); reintento en {espera}s")
            time.sleep(espera)
    raise RuntimeError(f"No se pudo consultar {ciudad['id']}: {ultimo_error}")


def construir_eventos(ciudad, respuesta, ciclo, id_captura, fecha_captura_utc):
    """Convierte la respuesta horaria de la API en eventos planos (uno por hora)."""
    horario = respuesta.get("hourly") or {}
    tiempos = horario.get("time") or []
    offset = int(respuesta.get("utc_offset_seconds", 0))
    # Hora local actual de la ciudad, truncada a la hora (mismo formato que la API).
    ahora_local = (fecha_captura_utc + timedelta(seconds=offset)).strftime("%Y-%m-%dT%H:00")

    eventos, descartados = [], 0
    for i, hora in enumerate(tiempos):
        valores = {v: (horario.get(v) or [None] * len(tiempos))[i] for v in VARIABLES}
        if all(valores[v] is None for v in VARIABLES):
            descartados += 1            # hora sin ningun dato: no aporta
            continue
        eventos.append({
            "id_medicion": f"{ciudad['id']}_{hora}",
            "ciudad_id": ciudad["id"],
            "ciudad": ciudad["nombre"],
            "region": ciudad["region"],
            "latitud": ciudad["lat"],
            "longitud": ciudad["lon"],
            "hora_local": hora,                      # ej. 2026-11-30T14:00
            "pm2_5": valores["pm2_5"],               # ug/m3
            "pm10": valores["pm10"],                 # ug/m3
            "uv_index": valores["uv_index"],
            "es_pronostico": hora > ahora_local,     # comparacion ISO valida como texto
            "fecha_captura": fecha_captura_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "id_captura": id_captura,
            "ciclo": ciclo,
            "fuente": "open-meteo-cams",
        })
    return eventos, descartados


def crear_productor():
    from kafka import KafkaProducer  # import tardio: --dry-run no requiere kafka-python
    return KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        linger_ms=20,
        retries=5,
    )


def ejecutar_ciclo(productor, ciclo, args):
    fecha_captura = datetime.now(timezone.utc)
    id_captura = fecha_captura.strftime("%Y%m%dT%H%M%SZ")
    print(f"\n=== Ciclo {ciclo} | captura {id_captura} | topico '{TOPICO}' | broker {BROKER} ===")

    total_pub, total_desc, ciudades_err = 0, 0, []
    for ciudad in CIUDADES:
        try:
            resp = consultar_ciudad(ciudad, args.past_days, args.forecast_days)
        except RuntimeError as e:
            print(f"  [ERROR] {e}")
            ciudades_err.append(ciudad["id"])
            continue

        eventos, desc = construir_eventos(ciudad, resp, ciclo, id_captura, fecha_captura)
        total_desc += desc

        if args.dry_run:
            for ev in eventos[:3]:
                print("  [DRY-RUN]", json.dumps(ev, ensure_ascii=False))
            total_pub += len(eventos)
            continue

        futuros = [productor.send(TOPICO, key=ev["ciudad_id"], value=ev) for ev in eventos]
        productor.flush()
        ok, muestra = 0, None
        for f in futuros:
            try:
                meta = f.get(timeout=30)
                ok += 1
                muestra = muestra or meta
            except Exception as e:  # noqa: BLE001
                print(f"  [ERROR] envio fallido {ciudad['id']}: {e}")
        total_pub += ok
        detalle = f"particion={muestra.partition} offset={muestra.offset}" if muestra else "sin confirmacion"
        print(f"  {ciudad['id']:<13} eventos={ok:>4} descartados={desc:>3} | ejemplo {detalle}")

    print(f"--- Ciclo {ciclo}: publicados={total_pub} descartados={total_desc} "
          f"ciudades_con_error={ciudades_err or 'ninguna'}")
    return total_pub


def main():
    p = argparse.ArgumentParser(description="Productor Kafka Open-Meteo Air Quality (Chile)")
    p.add_argument("--ciclos", type=int, default=1, help="numero de ciclos de captura (0 = infinito)")
    p.add_argument("--intervalo", type=int, default=300, help="segundos entre ciclos")
    p.add_argument("--past-days", type=int, default=7, help="dias pasados a solicitar (max 92)")
    p.add_argument("--forecast-days", type=int, default=1, help="dias de pronostico (max 7)")
    p.add_argument("--dry-run", action="store_true", help="no publica en Kafka; muestra eventos")
    args = p.parse_args()

    productor = None if args.dry_run else crear_productor()
    total, ciclo = 0, 0
    try:
        while args.ciclos == 0 or ciclo < args.ciclos:
            ciclo += 1
            total += ejecutar_ciclo(productor, ciclo, args)
            if args.ciclos == 0 or ciclo < args.ciclos:
                print(f"Esperando {args.intervalo}s hasta el siguiente ciclo (Ctrl+C para detener)...")
                time.sleep(args.intervalo)
    except KeyboardInterrupt:
        print("\nDetenido por el usuario.")
    finally:
        if productor is not None:
            productor.flush()
            productor.close()
    print(f"\nTOTAL publicado en '{TOPICO}': {total} eventos en {ciclo} ciclo(s).")
    return 0 if total > 0 else 1


if __name__ == "__main__":
    sys.exit(main())
