# =============================================================================
# normalize_productos.py
#
# Step 2 del pipeline RAW -> STAGING: entidad PRODUCTOS.
#
# Replica el tratamiento aplicado en notebooks/AnEx_entidades.ipynb:
#   1) lee el archivo de productos con read_normalize (headers normalizados):
#        catalogo_productos.csv
#   2) homologa a un schema canonico en ingles:
#        - normaliza sku: trim + solo digitos (string)
#        - split categoria_subcategoria en category + subcategory
#        - limpia precio_lista: quita $, comas, espacios -> price (decimal)
#        - valida precio positivo (si no, null)
#        - limpia weight: quita letras -> weight (decimal)
#        - renombra campos a ingles
#   3) opcionalmente escribe el parquet consolidado a la capa staging
#
# Schema canonico de salida:
#   sku (string, solo digitos), product_name (string), category (string),
#   subcategory (string), price (decimal(10,2)), weight (decimal(10,2)),
#   supplier (string), description (string), available_stock (double),
#   created_date (date), is_active (boolean), load_date (date)
#
# Uso como modulo (step en otro script):
#     from normalize_productos import normalize_productos
#     stg = normalize_productos(spark, RAW_PATH)                       # solo DataFrame
#     stg = normalize_productos(spark, RAW_PATH, STAGING_OUTPUT_PATH, write=True)
#
# Requiere: pyspark, read_normalize.py (mismo directorio scripts/)
# =============================================================================

import os
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, split, trim, regexp_replace, when, lit, to_date, coalesce,
)

from read_normalize import read_normalize


# ============================================================
# CONFIGURACION (unico punto de cambio)
# ============================================================
# Nombre de archivo de productos.
PRODUCTOS_FILE = "catalogo_productos.csv"

# Separador entre categoría y subcategoría en el campo categoria_subcategoria.
# Ej.: "Electrónica > Computadoras"
CATEGORY_SEPARATOR = " > "

# Patrón para limpiar precio: quita $, comas, espacios.
# Ej.: "$1,299.00" -> "1299.00"
PRICE_CLEAN_PATTERN = r"[\$,\s]"

# Formatos de fecha para parsear con cascada (se prueba cada uno; lo que no
# matchee ningun formato -p.ej. texto con palabras- queda null).
DATE_FORMATS = ["yyyy-MM-dd", "dd/MM/yyyy", "MM/dd/yyyy", "yyyy/MM/dd",
                "dd-MM-yyyy", "MM-dd-yyyy"]


# Parsea una columna de fecha probando DATE_FORMATS en cascada.
# Se castea a string primero por si inferSchema la trajo como date/timestamp.
# Si ningun formato matchea (texto, palabras, basura) -> null.
def _parse_date(column):
    c = column.cast("string")
    return coalesce(*[to_date(c, fmt) for fmt in DATE_FORMATS])


# ============================================================
# HOMOLOGACION
# Mapea el DataFrame crudo (ya con headers normalizados) al schema canonico.
# ============================================================
def _homologate_productos(df: DataFrame) -> DataFrame:
    return (df
        # Normalizar SKU: trim + solo dígitos (string)
        .withColumn("sku", regexp_replace(trim(col("sku")), r"[^\d]", ""))

        # Renombrar nombre_producto -> product_name
        .withColumnRenamed("nombre_producto", "product_name")

        # Split categoria_subcategoria en category + subcategory
        .withColumn("category", trim(split(col("categoria_subcategoria"), CATEGORY_SEPARATOR)[0]))
        .withColumn("subcategory", trim(split(col("categoria_subcategoria"), CATEGORY_SEPARATOR)[1]))

        # Limpiar precio: quita $, comas, espacios -> decimal(10,2)
        .withColumn("price", regexp_replace(col("precio_lista"), PRICE_CLEAN_PATTERN, ""))
        .withColumn("price", col("price").cast("decimal(10,2)"))

        # Validar precio positivo (si no, null)
        .withColumn("price",
            when(col("price") > 0, col("price")).otherwise(None)
        )

        # Limpiar weight: quita letras -> decimal(10,2)
        .withColumn("weight", regexp_replace(col("peso"), r"[^\d\.]", ""))
        .withColumn("weight", col("weight").cast("decimal(10,2)"))

        # Parsear fecha_alta con cascada de formatos -> created_date (date)
        # Lo que no matchee ningun formato (texto/palabras) queda null.
        .withColumn("created_date", _parse_date(col("fecha_alta")))

        # Renombrar campos a inglés
        .withColumnRenamed("proveedor", "supplier")
        .withColumnRenamed("descripcion", "description")
        .withColumnRenamed("stock_disponible", "available_stock")
        .withColumnRenamed("activo", "is_active")

        # Seleccionar solo las columnas del schema canonico
        .select(
            col("sku"),
            col("product_name"),
            col("category"),
            col("subcategory"),
            col("price"),
            col("weight"),
            col("supplier"),
            col("description"),
            col("available_stock"),
            col("created_date"),
            col("is_active"),
        )
    )


def _read_source(spark: SparkSession, raw_path: str) -> DataFrame:
    file_path = os.path.join(raw_path, PRODUCTOS_FILE)
    return read_normalize(file_path, spark=spark)


# ============================================================
# ESCRITURA A STAGING
# ============================================================
def write_staging(stg: DataFrame, output_path: str, load_date: str = None) -> str:
    """Escribe el DataFrame staged de productos (ingesta puntual, overwrite completo)."""
    if not output_path:
        raise ValueError("output_path es obligatorio para escribir")
    dest = os.path.join(output_path, "productos")
    # Ingesta puntual: sobre-escritura completa, sin particionar.
    stg.write.mode("overwrite").parquet(dest)
    print(f"[productos] escrito: {dest} (load_date={load_date}, filas={stg.count()})")
    return dest


# ============================================================
# FUNCION PUBLICA (entrypoint del step)
# ============================================================
def normalize_productos(spark: SparkSession = None,
                        raw_path: str = None,
                        output_path: str = None,
                        write: bool = False,
                        load_date: str = None) -> DataFrame:
    """
    Procesa la entidad productos de RAW a STAGING y devuelve el DataFrame staged.

    Parametros:
      spark       : SparkSession. Si es None, se usa/crea con getOrCreate().
      raw_path    : carpeta con el archivo raw de productos (obligatorio).
      output_path : carpeta destino de la capa staging. Solo se usa si write=True;
                    el parquet se escribe (sobre-escritura completa) en
                    {output_path}/productos.
      write       : si True, persiste el parquet consolidado.
      load_date   : fecha de escritura (yyyy-MM-dd). Si None, se usa la de hoy.

    Retorna:
      DataFrame de PySpark con el schema canonico (sku string solo digitos, weight decimal) + load_date.
    """
    if spark is None:
        spark = SparkSession.builder.getOrCreate()
    if not raw_path:
        raise ValueError("raw_path es obligatorio")

    # 1) leer + homologar
    stg = _homologate_productos(_read_source(spark, raw_path))

    # 2) load_date = fecha de escritura del consolidado (tipo date)
    if load_date is None:
        load_date = datetime.now().strftime("%Y-%m-%d")
    stg = stg.withColumn("load_date", to_date(lit(load_date)))

    # 3) escritura opcional (sin quality gate; el gate vive en el orquestador)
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
             .appName("normalize_productos")
             .master("local[*]")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    df = normalize_productos(spark, RAW_PATH, STAGING_OUTPUT_PATH, write=True)
    df.printSchema()
    print("Total filas:", df.count())
    spark.stop()
