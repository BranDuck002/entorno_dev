# =============================================================================
# normalize_ordenes.py
#
# Step 3 del pipeline RAW -> STAGING: entidad ORDENES.
#
# Replica el tratamiento aplicado en notebooks/AnEx_entidades.ipynb:
#   1) lee los 2 archivos de órdenes con read_normalize (headers normalizados):
#        ordenes_2022_2023.parquet, ordenes_2024.parquet
#   2) homologa cada fuente a un schema canonico en ingles + columna `source_file`
#        ("ordenes_2022_2023" / "ordenes_2024")
#   3) une las 2 (unionByName)
#   4) opcionalmente escribe el parquet consolidado a la capa staging
#
# Schema canonico de salida:
#   order_id (string), customer_id (string), sku_product (string, solo digitos),
#   order_date (date), amount (decimal(12,2)), discount (decimal(12,2)),
#   channel_raw (string), payment_status_raw (string),
#   updated_at (date), source_file (string), load_date (date)
#
# Uso como modulo (step en otro script):
#     from normalize_ordenes import normalize_ordenes
#     stg = normalize_ordenes(spark, RAW_PATH)                       # solo DataFrame
#     stg = normalize_ordenes(spark, RAW_PATH, STAGING_OUTPUT_PATH, write=True)
#
# Requiere: pyspark, read_normalize.py (mismo directorio scripts/)
# =============================================================================

import os
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, split, trim, regexp_extract, regexp_replace, when, lit, to_date, coalesce,
)

from read_normalize import read_normalize


# ============================================================
# CONFIGURACION (unico punto de cambio)
# ============================================================
# Nombres de archivos de órdenes.
ORDENES_FILES = {
    "2022_2023": "ordenes_2022_2023.parquet",
    "2024": "ordenes_2024.parquet",
}

# Formatos de fecha para parsear con cascada (probando cada uno hasta encontrar match).
DATE_FORMATS = ["yyyy-MM-dd", "dd/MM/yyyy", "MM/dd/yyyy", "yyyy/MM/dd",
                "dd-MM-yyyy", "MM-dd-yyyy"]


# Parsea una columna de fecha probando DATE_FORMATS en cascada.
# Se castea a string primero por si la fuente la trajo como date/timestamp.
# Si ningun formato matchea (texto, palabras, basura) -> null.
def _parse_date(column):
    c = column.cast("string")
    return coalesce(*[to_date(c, fmt) for fmt in DATE_FORMATS])

# Patrón para separar canal de estatus de pago en ordenes_2022_2023.
# Ej.: "Online|Pendiente" -> canal=Online, estatus=Pendiente
CANAL_STATUS_PATTERN = r"^(.+?)[\|\-_]{1,3}\s*(.+)$"

# Patrón para limpiar monto: quita $, comas, espacios.
# Ej.: "$1,299.00" -> "1299.00"
AMOUNT_CLEAN_PATTERN = r"[\$,\s]"


# ============================================================
# HOMOLOGACION POR FUENTE
# Mapea el DataFrame crudo (ya con headers normalizados) al schema canonico.
# ============================================================
def _homologate_2022_2023(df: DataFrame) -> DataFrame:
    # Normalizar sku_product: trim + solo dígitos (string)
    sku_product = regexp_replace(trim(col("sku_producto")), r"[^\d]", "")

    # Parsear fecha con cascada de formatos
    order_date = _parse_date(col("fecha_orden"))

    # Split canal_estatus en channel_raw + payment_status_raw
    channel_raw = trim(regexp_extract(col("canal_estatus"), CANAL_STATUS_PATTERN, 1))
    payment_status_raw = trim(regexp_extract(col("canal_estatus"), CANAL_STATUS_PATTERN, 2))

    # Limpiar monto
    amount = (regexp_replace(col("monto_total"), AMOUNT_CLEAN_PATTERN, "")
              .cast("decimal(12,2)"))

    # Descuento no existe en 2022_2023 -> 0.0
    discount = lit(0.0).cast("decimal(12,2)")

    # Parsear fecha de actualización
    updated_at = _parse_date(col("fecha_actualizacion"))

    return (df
        .withColumn("order_id", col("order_id").cast("string"))
        .withColumn("customer_id", col("id_cliente").cast("string"))
        .withColumn("sku_product", sku_product)
        .withColumn("order_date", order_date)
        .withColumn("amount", amount)
        .withColumn("discount", discount)
        .withColumn("channel_raw", channel_raw)
        .withColumn("payment_status_raw", payment_status_raw)
        .withColumn("updated_at", updated_at)
        .withColumn("source_file", lit("ordenes_2022_2023"))
        .select(
            col("order_id"),
            col("customer_id"),
            col("sku_product"),
            col("order_date"),
            col("amount"),
            col("discount"),
            col("channel_raw"),
            col("payment_status_raw"),
            col("updated_at"),
            col("source_file"),
        )
    )


def _homologate_2024(df: DataFrame) -> DataFrame:
    # Renombrar campos al schema estándar
    df = (df
        .withColumnRenamed("orden_id", "order_id")
        .withColumnRenamed("cliente_id", "customer_id")
        .withColumnRenamed("producto_sku", "sku_product_raw")
        .withColumnRenamed("canal_venta", "channel_raw")
        .withColumnRenamed("estatus_pago", "payment_status_raw")
        .withColumnRenamed("fecha_compra", "order_date_raw")
        .withColumnRenamed("monto", "amount_raw")
        .withColumnRenamed("descuento_aplicado", "discount_raw")
        .withColumnRenamed("fecha_modificacion", "updated_at_raw")
    )

    # Normalizar sku_product: trim + solo dígitos (string)
    sku_product = regexp_replace(trim(col("sku_product_raw")), r"[^\d]", "")

    # Parsear fecha con cascada
    order_date = _parse_date(col("order_date_raw"))
    updated_at = _parse_date(col("updated_at_raw"))

    # Castear monto y descuento
    amount = col("amount_raw").cast("decimal(12,2)")
    discount = col("discount_raw").cast("decimal(12,2)")

    return (df
        .withColumn("sku_product", sku_product)
        .withColumn("order_date", order_date)
        .withColumn("amount", amount)
        .withColumn("discount", discount)
        .withColumn("updated_at", updated_at)
        .withColumn("source_file", lit("ordenes_2024"))
        .select(
            col("order_id").cast("string"),
            col("customer_id").cast("string"),
            col("sku_product"),
            col("order_date"),
            col("amount"),
            col("discount"),
            col("channel_raw"),
            col("payment_status_raw"),
            col("updated_at"),
            col("source_file"),
        )
    )


_HOMOLOGATORS = {
    "2022_2023": _homologate_2022_2023,
    "2024": _homologate_2024,
}


def _read_source(spark: SparkSession, raw_path: str, key: str) -> DataFrame:
    file_path = os.path.join(raw_path, ORDENES_FILES[key])
    return read_normalize(file_path, spark=spark)


# ============================================================
# ESCRITURA A STAGING
# ============================================================
def write_staging(stg: DataFrame, output_path: str, load_date: str = None) -> str:
    """Escribe el DataFrame staged de ordenes particionado por load_date."""
    if not output_path:
        raise ValueError("output_path es obligatorio para escribir")
    dest = os.path.join(output_path, "ordenes")
    # Particionado por load_date -> {dest}/load_date=YYYY-MM-DD/
    stg.write.mode("overwrite").partitionBy("load_date").parquet(dest)
    print(f"[ordenes] escrito: {dest} (load_date={load_date}, filas={stg.count()})")
    return dest


# ============================================================
# FUNCION PUBLICA (entrypoint del step)
# ============================================================
def normalize_ordenes(spark: SparkSession = None,
                      raw_path: str = None,
                      output_path: str = None,
                      write: bool = False,
                      load_date: str = None) -> DataFrame:
    """
    Procesa la entidad ordenes de RAW a STAGING y devuelve el DataFrame staged.

    Parametros:
      spark       : SparkSession. Si es None, se usa/crea con getOrCreate().
      raw_path    : carpeta con los archivos raw de ordenes (obligatorio).
      output_path : carpeta destino de la capa staging. Solo se usa si write=True;
                    el parquet se escribe particionado en
                    {output_path}/ordenes/load_date=YYYY-MM-DD.
      write       : si True, persiste el parquet consolidado.
      load_date   : fecha de escritura (yyyy-MM-dd). Si None, se usa la de hoy.

    Retorna:
      DataFrame de PySpark con el schema canonico (sku_product solo digitos) + source_file + load_date.
    """
    if spark is None:
        spark = SparkSession.builder.getOrCreate()
    if not raw_path:
        raise ValueError("raw_path es obligatorio")

    # 1-2) leer + homologar cada fuente
    homologados = {
        key: _HOMOLOGATORS[key](_read_source(spark, raw_path, key))
        for key in ORDENES_FILES
    }

    # 3) union de las 2 fuentes (mismo schema garantizado por la homologacion)
    df_iter = iter(homologados.values())
    unificado = next(df_iter)
    for df in df_iter:
        unificado = unificado.unionByName(df)

    # 4) Eliminar duplicados exactos (sin regla de negocio de prioridad aquí)
    stg = unificado.dropDuplicates()

    # 5) load_date = fecha de escritura del consolidado (tipo date)
    if load_date is None:
        load_date = datetime.now().strftime("%Y-%m-%d")
    stg = stg.withColumn("load_date", to_date(lit(load_date)))

    # 6) escritura opcional (sin quality gate; el gate vive en el orquestador)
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
             .appName("normalize_ordenes")
             .master("local[*]")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    df = normalize_ordenes(spark, RAW_PATH, STAGING_OUTPUT_PATH, write=True)
    df.printSchema()
    print("Total filas:", df.count())
    df.groupBy("source_file").count().show()
    spark.stop()
