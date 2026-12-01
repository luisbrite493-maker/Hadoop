#!/usr/bin/env bash
# Transfiere los JSON de Spark a Google Sheets (requiere proyecto/.env.local).
#   ./06_publicar_sheets.sh               publica
#   ./06_publicar_sheets.sh --verificar   publica y compara Sheets vs JSON
#   ./06_publicar_sheets.sh --solo-csv    solo genera CSV (transferencia manual)
source "$(dirname "$0")/comun.sh"
activar_venv
export DATA_DIR_HOST="$PROY/datos"
titulo "Publicacion JSON -> Google Sheets"
python "$PROY/publicacion/publicar_sheets.py" "$@"
