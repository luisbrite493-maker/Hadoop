#!/usr/bin/env bash
# Prepara una instancia Ubuntu 22.04/24.04 en AWS EC2 (ejecutar UNA vez).
# Instala Docker + Compose v2, Python venv, crea swap y el entorno virtual del productor.
set -euo pipefail
RAIZ="$(cd "$(dirname "$0")/../.." && pwd)"
VENV="${VENV:-$HOME/kafka-lab-venv}"

echo "== Paquetes del sistema =="
sudo apt-get update -y
sudo apt-get install -y docker.io git python3-venv python3-pip curl
sudo apt-get install -y docker-compose-v2 || sudo apt-get install -y docker-compose-plugin
sudo systemctl enable --now docker
sudo usermod -aG docker "$USER" || true

echo "== Swap de 4 GB (margen de memoria para Kafka + Spark + HDFS) =="
if ! sudo swapon --show | grep -q /swapfile; then
  sudo fallocate -l 4G /swapfile && sudo chmod 600 /swapfile
  sudo mkswap /swapfile && sudo swapon /swapfile
  echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
fi

echo "== Entorno virtual Python del productor y publicador: $VENV =="
python3 -m venv "$VENV"
"$VENV/bin/pip" install --upgrade pip
"$VENV/bin/pip" install -r "$RAIZ/proyecto/requirements.txt"
"$VENV/bin/python" -c "import requests, kafka, gspread; print('Entorno Python preparado correctamente')"

mkdir -p "$RAIZ/proyecto/datos"
echo
echo "Listo. Cierre la sesion SSH y vuelva a entrar para usar docker sin sudo."
