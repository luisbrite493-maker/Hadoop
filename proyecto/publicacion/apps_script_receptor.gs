/**
 * Receptor Google Apps Script: recibe los resultados JSON de Spark (enviados
 * desde EC2 por publicar_sheets.py) y los escribe en esta hoja de calculo.
 *
 * Instalacion (una vez):
 *  1. En la hoja de Google Sheets: Extensiones -> Apps Script.
 *  2. Pegar este codigo, cambiar CLAVE por un texto secreto propio y guardar.
 *  3. Implementar -> Nueva implementacion -> tipo "Aplicacion web".
 *     Ejecutar como: Yo.  Quien tiene acceso: Cualquier usuario.
 *  4. Autorizar y copiar la URL que termina en /exec.
 *  5. En EC2, en proyecto/.env.local: APPS_SCRIPT_URL=<url> y APPS_SCRIPT_CLAVE=<CLAVE>
 *
 * No calcula indicadores: solo escribe los valores que ya calculo Spark.
 */
var CLAVE = 'cambiar-esta-clave';

function doPost(e) {
  var datos;
  try {
    datos = JSON.parse(e.postData.contents);
  } catch (err) {
    return responder({ok: false, error: 'JSON invalido'});
  }
  if (datos.clave !== CLAVE) {
    return responder({ok: false, error: 'clave incorrecta'});
  }

  var libro = SpreadsheetApp.getActiveSpreadsheet();
  var leidas = {};

  // Reemplaza cada pestana con la matriz recibida (fila 1 = encabezados)
  Object.keys(datos.tablas).forEach(function (nombre) {
    var matriz = datos.tablas[nombre];
    var hoja = libro.getSheetByName(nombre) || libro.insertSheet(nombre);
    hoja.clearContents();
    if (matriz.length > 0) {
      hoja.getRange(1, 1, matriz.length, matriz[0].length).setValues(matriz);
    }
    leidas[nombre] = hoja.getDataRange().getValues();   // releidas para verificar
  });

  // Historial: una fila por ejecucion (evidencia de actualizacion automatica)
  if (datos.historial && datos.historial.length > 1) {
    var hist = libro.getSheetByName('Historial_Cortes') || libro.insertSheet('Historial_Cortes');
    if (hist.getLastRow() === 0) {
      hist.appendRow(datos.historial[0]);
    }
    hist.appendRow(datos.historial[1]);
  }

  return responder({ok: true, tablas: leidas, url: libro.getUrl()});
}

function responder(obj) {
  return ContentService.createTextOutput(JSON.stringify(obj))
    .setMimeType(ContentService.MimeType.JSON);
}
