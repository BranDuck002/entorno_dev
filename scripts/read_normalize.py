# =============================================================================
# read_normalize.py
#
# Módulo de lectura/normalización para PySpark.
#
# Expone la función `read_normalize`, que lee UN archivo (.csv, .txt, .xlsx o
# .parquet), normaliza los nombres de sus columnas (minúsculas, sin espacios ni
# caracteres especiales) y devuelve un DataFrame de PySpark listo para seguir
# trabajando en otro script o notebook. No escribe nada a disco.
#
# Uso típico en un notebook/script con Spark ya iniciado:
#
#     from read_normalize import read_normalize
#     df = read_normalize("ruta/al/archivo.csv", spark=spark)
#     df.show()
#
# Si no se pasa una SparkSession, se toma/crea la activa con getOrCreate().
#
# Requiere: pyspark y, solo para leer .xlsx, openpyxl
#   python -m pip install pyspark openpyxl
# =============================================================================

import os
import re
import unicodedata

from pyspark.sql import SparkSession, DataFrame


# Normaliza un texto para usarlo como nombre de columna:
#   - a minúsculas
#   - descomposición Unicode (NFKD) + eliminación de marcas: convierte letras
#     acentuadas a su forma base ASCII (á->a, ñ->n, ü->u, ²->2, ...)
#   - espacios -> "_"
#   - "/" -> "_"
#   - elimina cualquier otro caracter que no sea alfanumérico o "_"
#   - colapsa "_" consecutivos en uno solo
# Nota: los "_" al inicio o fin se conservan (pero nunca repetidos).
def normalize_text(text):
    text = "" if text is None else str(text)
    text = text.strip().lower()
    # Descompone cada caracter en letra base + marca (tilde/diéresis) y descarta
    # las marcas combinantes, dejando solo la base ASCII.
    text = unicodedata.normalize("NFKD", text)
    text = "".join(c for c in text if not unicodedata.combining(c))
    text = re.sub(r"\s+", "_", text)
    text = text.replace("/", "_")
    text = re.sub(r"[^\w_]", "", text)
    text = re.sub(r"_+", "_", text)
    return text


# Renombra todas las columnas de un DataFrame de Spark aplicando normalize_text.
def _normalize_columns(df):
    new_names = [normalize_text(col) for col in df.columns]
    return df.toDF(*new_names)


# Encodings a probar, en orden, para archivos de texto.
ENCODINGS_TO_TRY = ["utf-8-sig", "utf-8", "cp1252", "latin-1"]

# Spark lee con charsets de Java, cuyos nombres difieren de los de Python.
# Este mapeo traduce el encoding detectado (nombre Python) al charset Java
# equivalente que entiende la opción "encoding" de Spark CSV.
PY_TO_JAVA_ENCODING = {
    "utf-8-sig": "UTF-8",     # Java no tiene "-sig"; el BOM se descarta solo.
    "utf-8": "UTF-8",
    "cp1252": "windows-1252",
    "latin-1": "ISO-8859-1",
}


# Detecta el encoding de un archivo de texto probando ENCODINGS_TO_TRY en orden
# y devolviendo el primero que logre decodificar todo el contenido, ya traducido
# al nombre de charset que entiende Java/Spark. Si ninguno funciona, lanza
# ValueError. (Spark CSV no reintenta encodings, por eso la detección se hace
# antes con Python.)
def _detect_encoding(file_path):
    with open(file_path, "rb") as fh:
        raw = fh.read()
    for encoding in ENCODINGS_TO_TRY:
        try:
            raw.decode(encoding)
            java_encoding = PY_TO_JAVA_ENCODING.get(encoding, encoding)
            print(f"Encoding detectado: {encoding} -> {java_encoding} -> {os.path.basename(file_path)}")
            return java_encoding
        except UnicodeDecodeError:
            continue
    raise ValueError(f"No se pudo decodificar el archivo con encodings soportados: {file_path}")


# Lee un archivo de texto delimitado (.csv o .txt) con Spark y devuelve el
# DataFrame con encabezado normalizado. `delimiter` define el separador.
# Si `encoding` es None, se detecta automáticamente probando varios encodings.
def _read_delimited(spark, file_path, delimiter, encoding, header):
    if encoding is None:
        encoding = _detect_encoding(file_path)
    df = (
        spark.read
        .option("header", header)
        .option("sep", delimiter)
        .option("encoding", encoding)
        .option("inferSchema", True)
        .csv(file_path)
    )
    return _normalize_columns(df)


# Lee la primera hoja de un .xlsx con openpyxl (Spark no lee xlsx nativo),
# construye un DataFrame de Spark y normaliza el encabezado. La primera fila se
# trata como encabezado.
def _read_xlsx(spark, file_path):
    from openpyxl import load_workbook

    workbook = load_workbook(filename=file_path, read_only=True, data_only=True)
    if len(workbook.sheetnames) > 1:
        print(f"Advertencia: {file_path} tiene {len(workbook.sheetnames)} hojas. Se usará solo la primera.")
    sheet = workbook[workbook.sheetnames[0]]
    rows = list(sheet.iter_rows(values_only=True))
    if not rows:
        # Sin filas -> DataFrame vacío sin columnas.
        return spark.createDataFrame([], schema="struct<>")
    header = [normalize_text(col) for col in rows[0]]
    data_rows = [tuple(r) for r in rows[1:]]
    return spark.createDataFrame(data_rows, schema=header)


# Lee un .parquet con Spark y devuelve el DataFrame con encabezado normalizado.
def _read_parquet(spark, file_path):
    df = spark.read.parquet(file_path)
    return _normalize_columns(df)


# -----------------------------------------------------------------------------
# Función pública: lee un único archivo y devuelve un DataFrame de PySpark con
# los nombres de columnas normalizados.
#
# Parámetros:
#   file_path : ruta del archivo a leer (.csv, .txt, .xlsx o .parquet).
#   spark     : SparkSession a usar. Si es None, se usa/crea con getOrCreate().
#   delimiter : separador para archivos de texto. Si es None se infiere por
#               extensión ("," para .csv, "|" para .txt).
#   encoding  : codificación para archivos de texto. Si es None (default), se
#               detecta automáticamente probando utf-8-sig, utf-8, cp1252 y
#               latin-1, en ese orden.
#   header    : True si la primera fila de un archivo de texto es encabezado.
#
# Retorna:
#   DataFrame de PySpark con las columnas ya normalizadas.
#
# Lanza ValueError si el archivo no existe o la extensión no es soportada.
# -----------------------------------------------------------------------------
def read_normalize(file_path, spark=None, delimiter=None, encoding=None, header=True):
    if not os.path.isfile(file_path):
        raise ValueError(f"El archivo no existe: {file_path}")

    if spark is None:
        spark = SparkSession.builder.getOrCreate()

    ext = os.path.splitext(file_path)[1].lower()

    if ext == ".csv":
        return _read_delimited(spark, file_path, delimiter or ",", encoding, header)
    elif ext == ".txt":
        return _read_delimited(spark, file_path, delimiter or "|", encoding, header)
    elif ext == ".xlsx":
        return _read_xlsx(spark, file_path)
    elif ext == ".parquet":
        return _read_parquet(spark, file_path)
    else:
        raise ValueError(f"Extensión no soportada: {ext} ({file_path})")
