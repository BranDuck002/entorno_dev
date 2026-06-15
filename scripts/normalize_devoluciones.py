# =============================================================================
# normalize_devoluciones.py
#
# Step 4 del pipeline RAW -> STAGING: entidad DEVOLUCIONES.
#
# Replica el tratamiento aplicado en notebooks/AnEx_entidades.ipynb:
#   1) lee el archivo de devoluciones con read_normalize (headers normalizados):
#        devoluciones.txt (pipe-delimited)
#   2) homologa a un schema canonico en ingles:
#        - renombra campos al estándar
#        - parsea fecha con cascada de formatos
#        - clasifica razon_devolucion en categorías via regex
#        - castea tipos (int, decimal)
#   3) agrega load_date = fecha de escritura
#   4) opcionalmente escribe el parquet consolidado a la capa staging
#
# Schema canonico de salida:
#   return_id (string), order_id (string), request_date (date),
#   days_to_return (int), refund_amount (decimal(12,2)),
#   return_status (string), return_category (string),
#   return_reason_original (string), additional_notes (string),
#   load_date (date)
#
# Uso como modulo (step en otro script):
#     from normalize_devoluciones import normalize_devoluciones
#     stg = normalize_devoluciones(spark, RAW_PATH)                       # solo DataFrame
#     stg = normalize_devoluciones(spark, RAW_PATH, STAGING_OUTPUT_PATH, write=True)
#
# Requiere: pyspark, read_normalize.py (mismo directorio scripts/)
# =============================================================================

import os
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, trim, when, lit, to_date, coalesce,
)

from read_normalize import read_normalize


# ============================================================
# CONFIGURACION (unico punto de cambio)
# ============================================================
# Nombre de archivo de devoluciones.
DEVOLUCIONES_FILE = "devoluciones.txt"

# Formatos de fecha para parsear con cascada.
DATE_FORMATS = ["yyyy-MM-dd", "dd/MM/yyyy", "MM/dd/yyyy", "yyyy/MM/dd",
                "dd-MM-yyyy", "MM-dd-yyyy"]


# Parsea una columna de fecha probando DATE_FORMATS en cascada.
# Se castea a string primero por si inferSchema la trajo como date/timestamp.
# Si ningun formato matchea (texto, palabras, basura) -> null.
def _parse_date(column):
    c = column.cast("string")
    return coalesce(*[to_date(c, fmt) for fmt in DATE_FORMATS])

# Patrones para clasificar razon_devolucion en categorías.
# Orden importa: se aplica la PRIMERA coincidencia.
RETURN_REASON_PATTERNS = {
    "PRODUCTO_DAÑADO": r"(?i)(roto|dañad|golpead|defectuo|maltrat|rayad|quebrad|averi)",
    "TALLA_INCORRECTA": r"(?i)(talla|no me qued[óo]|medida|grande|chic[oa]|pequeñ|ajust|equivocad)",
    "NO_LLEGO": r"(?i)(no lleg[óo]|no recib[íi]|perdido|tránsito|nunca lleg|extravi|no entregaron)",
    "ARREPENTIMIENTO": r"(?i)(no lo quiero|por error|cambié de opinión|arrepent|ya no|no me gust)",
}


# ============================================================
# HOMOLOGACION
# Mapea el DataFrame crudo (ya con headers normalizados) al schema canonico.
# ============================================================
def _homologate_devoluciones(df: DataFrame) -> DataFrame:
    # Renombrar campos al schema estándar
    df = (df
        .withColumnRenamed("devolucion_id", "return_id")
        .withColumnRenamed("fecha_solicitud", "request_date_raw")
        .withColumnRenamed("dias_para_devolucion", "days_to_return_raw")
        .withColumnRenamed("monto_reembolso", "refund_amount_raw")
        .withColumnRenamed("estatus_devolucion", "return_status")
        .withColumnRenamed("motivo_adicional", "additional_notes")
    )

    # Parsear fecha con cascada de formatos
    request_date = _parse_date(col("request_date_raw"))

    # Castear dias_para_devolucion a int (puede venir como string)
    days_to_return = col("days_to_return_raw").cast("int")

    # Castear monto_reembolso a decimal(12,2)
    refund_amount = col("refund_amount_raw").cast("decimal(12,2)")

    # Clasificación de razon_devolucion con cascada de regex
    # Inicia con "OTRO" y actualiza si coincide un patrón
    return_category = lit("OTRO")
    for category, pattern in RETURN_REASON_PATTERNS.items():
        return_category = when(
            (return_category == "OTRO") & col("razon_devolucion").rlike(pattern),
            lit(category)
        ).otherwise(return_category)

    # Preservar razon original para auditoría
    return_reason_original = col("razon_devolucion")

    return (df
        .withColumn("return_id", col("return_id").cast("string"))
        .withColumn("order_id", col("order_id").cast("string"))
        .withColumn("request_date", request_date)
        .withColumn("days_to_return", days_to_return)
        .withColumn("refund_amount", refund_amount)
        .withColumn("return_status", trim(col("return_status")))
        .withColumn("return_category", return_category)
        .withColumn("return_reason_original", return_reason_original)
        .withColumn("additional_notes", trim(col("additional_notes")))
        .select(
            col("return_id"),
            col("order_id"),
            col("request_date"),
            col("days_to_return"),
            col("refund_amount"),
            col("return_status"),
            col("return_category"),
            col("return_reason_original"),
            col("additional_notes"),
        )
    )


def _read_source(spark: SparkSession, raw_path: str) -> DataFrame:
    file_path = os.path.join(raw_path, DEVOLUCIONES_FILE)
    # .txt -> read_normalize usa delimiter="|" por defecto.
    return read_normalize(file_path, spark=spark)


# ============================================================
# ESCRITURA A STAGING
# ============================================================
def write_staging(stg: DataFrame, output_path: str, load_date: str = None) -> str:
    """Escribe el DataFrame staged de devoluciones particionado por load_date."""
    if not output_path:
        raise ValueError("output_path es obligatorio para escribir")
    dest = os.path.join(output_path, "devoluciones")
    # Particionado por load_date -> {dest}/load_date=YYYY-MM-DD/
    stg.write.mode("overwrite").partitionBy("load_date").parquet(dest)
    print(f"[devoluciones] escrito: {dest} (load_date={load_date}, filas={stg.count()})")
    return dest


# ============================================================
# FUNCION PUBLICA (entrypoint del step)
# ============================================================
def normalize_devoluciones(spark: SparkSession = None,
                          raw_path: str = None,
                          output_path: str = None,
                          write: bool = False,
                          load_date: str = None) -> DataFrame:
    """
    Procesa la entidad devoluciones de RAW a STAGING y devuelve el DataFrame staged.

    Parametros:
      spark       : SparkSession. Si es None, se usa/crea con getOrCreate().
      raw_path    : carpeta con el archivo raw de devoluciones (obligatorio).
      output_path : carpeta destino de la capa staging. Solo se usa si write=True;
                    el parquet se escribe particionado en
                    {output_path}/devoluciones/load_date=YYYY-MM-DD.
      write       : si True, persiste el parquet consolidado.
      load_date   : fecha de escritura (yyyy-MM-dd). Si None, se usa la de hoy.

    Retorna:
      DataFrame de PySpark con el schema canonico + load_date.
    """
    if spark is None:
        spark = SparkSession.builder.getOrCreate()
    if not raw_path:
        raise ValueError("raw_path es obligatorio")

    # 1) leer + homologar
    stg = _homologate_devoluciones(_read_source(spark, raw_path))

    # 2) Eliminar duplicados exactos
    stg = stg.dropDuplicates()

    # 3) load_date = fecha de escritura del consolidado (tipo date)
    if load_date is None:
        load_date = datetime.now().strftime("%Y-%m-%d")
    stg = stg.withColumn("load_date", to_date(lit(load_date)))

    # 4) escritura opcional (sin quality gate; el gate vive en el orquestador)
    if write:
        write_staging(stg, output_path, load_date)

    return stg


# Permite ejecutar el step de forma aislada para pruebas rapidas.
if __name__ == "__main__":
    RAW_PATH = os.environ.get("RAW_PATH", "/workspace/data/raw")
    STAGING_OUTPUT_PATH = os.environ.get(
        "STAGING_OUTPUT_PATH", "/workspace/data/warehouse/staging"
    )

    spark = (SparkSession.builder
             .appName("normalize_devoluciones")
             .master("local[*]")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    df = normalize_devoluciones(spark, RAW_PATH, STAGING_OUTPUT_PATH, write=True)
    df.printSchema()
    print("Total filas:", df.count())
    df.groupBy("return_category").count().show()
    spark.stop()
