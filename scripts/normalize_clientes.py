# =============================================================================
# normalize_clientes.py
#
# Step 1 del pipeline RAW -> STAGING: entidad CLIENTES.
#
# Replica el tratamiento aplicado en notebooks/AnEx_entidades.ipynb:
#   1) lee los 3 archivos de clientes con read_normalize (headers normalizados):
#        clientes_cdmx.csv, clientes_gdl_mty.csv, clientes_resto.parquet
#   2) homologa cada fuente a un schema canonico en ingles + columna `origin`
#        ("cdmx" / "gdl_mty" / "resto")
#   3) une las 3 (unionByName)
#   4) limpieza de staging: email lower+trim, trim de texto, dedup por customer_id
#   5) agrega `load_date` = fecha (yyyy-MM-dd) de escritura del consolidado
#   6) opcionalmente escribe el parquet consolidado a la capa staging
#
# Schema canonico de salida:
#   customer_id (string), complete_name (string), email (string),
#   gender (string), registration_date (date), state (string),
#   municipality (string), phone (string), phone_extension (string),
#   zip_code (string), is_active (boolean), origin (string),
#   load_date (date)
#
# Nota phone/phone_extension: solo la fuente `resto` trae extension mezclada en
# el telefono; se separa en dos columnas. cdmx y gdl_mty no traen extension, por
# lo que phone_extension queda null para que las 3 conserven el mismo schema.
#
# Uso como modulo (step en otro script):
#     from normalize_clientes import normalize_clientes
#     stg = normalize_clientes(spark, RAW_PATH)                       # solo DataFrame
#     stg = normalize_clientes(spark, RAW_PATH, STAGING_OUTPUT_PATH, write=True)
#
# Requiere: pyspark, read_normalize.py (mismo directorio scripts/)
# =============================================================================

import os
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, concat_ws, to_date, from_unixtime, lit, lower, trim,
    regexp_extract, when, coalesce,
)

from read_normalize import read_normalize


# ============================================================
# CONFIGURACION (unico punto de cambio)
# ============================================================
# Nombre de archivo por fuente.
CLIENTES_FILES = {
    "cdmx": "clientes_cdmx.csv",
    "gdl_mty": "clientes_gdl_mty.csv",
    "resto": "clientes_resto.parquet",
}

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

# Patrones para separar telefono base de su extension (solo aplica a `resto`,
# donde phone trae la extension mezclada, p.ej. "55-1234-5678 ext. 90").
#   PHONE_BASE_PATTERN: captura la parte numerica inicial (digitos, -, espacios,
#                       parentesis, +) antes de la extension.
#   PHONE_EXT_PATTERN : captura los digitos de la extension tras ext./x/EXT.
PHONE_BASE_PATTERN = r"^([\d\-\s\(\)\+]+)"
PHONE_EXT_PATTERN = r"(?:ext\.?|x|EXT)\s*(\d+)"

# Campos de texto a los que se aplica trim en la etapa de staging.
TEXT_FIELDS = ["complete_name", "state", "municipality"]


# ============================================================
# HOMOLOGACION POR FUENTE
# Cada funcion mapea el DataFrame crudo (ya con headers normalizados)
# al schema canonico en ingles e inyecta la columna `origin`.
# ============================================================
def _homologate_cdmx(df: DataFrame) -> DataFrame:
    return df.select(
        col("cliente_id").cast("string").alias("customer_id"),
        concat_ws(" ", col("nombre"), col("apellido_paterno_materno")).alias("complete_name"),
        col("email").cast("string").alias("email"),
        col("genero").cast("string").alias("gender"),
        _parse_date(col("fecha_registro")).alias("registration_date"),
        col("estado").cast("string").alias("state"),
        col("alcaldia_municipio").cast("string").alias("municipality"),
        col("telefono").cast("string").alias("phone"),
        lit(None).cast("string").alias("phone_extension"),
        col("codigo_postal").cast("string").alias("zip_code"),
        col("activo_flag").cast("boolean").alias("is_active"),
        lit("cdmx").alias("origin"),
    )


def _homologate_gdl_mty(df: DataFrame) -> DataFrame:
    return df.select(
        col("customer_id").cast("string").alias("customer_id"),
        concat_ws(" ", col("first_name"), col("last_name")).alias("complete_name"),
        col("email_address").cast("string").alias("email"),
        col("gender").cast("string").alias("gender"),
        _parse_date(col("registration_date")).alias("registration_date"),
        col("state").cast("string").alias("state"),
        lit(None).cast("string").alias("municipality"),
        col("phone").cast("string").alias("phone"),
        lit(None).cast("string").alias("phone_extension"),
        col("zip_code").cast("string").alias("zip_code"),
        col("is_active").cast("boolean").alias("is_active"),
        lit("gdl_mty").alias("origin"),
    )


def _homologate_resto(df: DataFrame) -> DataFrame:
    return df.select(
        col("cliente_id").cast("string").alias("customer_id"),
        col("nombre_completo").cast("string").alias("complete_name"),
        col("email").cast("string").alias("email"),
        col("genero").cast("string").alias("gender"),
        # fecha_registro viene como epoch en segundos (bigint) -> date
        to_date(from_unixtime(col("fecha_registro"))).alias("registration_date"),
        col("estado").cast("string").alias("state"),
        lit(None).cast("string").alias("municipality"),
        # telefono trae la extension mezclada -> separar en phone + phone_extension
        trim(regexp_extract(col("telefono"), PHONE_BASE_PATTERN, 1)).alias("phone"),
        when(regexp_extract(col("telefono"), PHONE_EXT_PATTERN, 1) == "", None)
            .otherwise(regexp_extract(col("telefono"), PHONE_EXT_PATTERN, 1))
            .alias("phone_extension"),
        col("codigo_postal").cast("string").alias("zip_code"),
        col("activo_flag").cast("boolean").alias("is_active"),
        lit("resto").alias("origin"),
    )


_HOMOLOGATORS = {
    "cdmx": _homologate_cdmx,
    "gdl_mty": _homologate_gdl_mty,
    "resto": _homologate_resto,
}


def _read_source(spark: SparkSession, raw_path: str, key: str) -> DataFrame:
    file_path = os.path.join(raw_path, CLIENTES_FILES[key])
    return read_normalize(file_path, spark=spark)


# ============================================================
# ESCRITURA A STAGING
# ============================================================
def write_staging(stg: DataFrame, output_path: str, load_date: str = None) -> str:
    """Escribe el DataFrame staged de clientes particionado por origin."""
    if not output_path:
        raise ValueError("output_path es obligatorio para escribir")
    dest = os.path.join(output_path, "clientes")
    # Particionado por origin -> {dest}/origin=<fuente>/
    # overwrite estatico (default de Spark): reescribe todo el directorio clientes/
    # en cada corrida, no particion por particion. Como el DataFrame trae las 3
    # regiones, es recarga total, no selectiva.
    stg.write.mode("overwrite").partitionBy("origin").parquet(dest)
    print(f"[clientes] escrito: {dest} (load_date={load_date}, filas={stg.count()})")
    return dest


# ============================================================
# FUNCION PUBLICA (entrypoint del step)
# ============================================================
def normalize_clientes(spark: SparkSession = None,
                       raw_path: str = None,
                       output_path: str = None,
                       write: bool = False,
                       load_date: str = None) -> DataFrame:
    """
    Procesa la entidad clientes de RAW a STAGING y devuelve el DataFrame staged.

    Parametros:
      spark       : SparkSession. Si es None, se usa/crea con getOrCreate().
      raw_path    : carpeta con los archivos raw de clientes (obligatorio).
      output_path : carpeta destino de la capa staging. Solo se usa si write=True;
                    el parquet se escribe particionado por origin en
                    {output_path}/clientes/origin=<fuente>.
      write       : si True, persiste el parquet consolidado.
      load_date   : fecha de escritura (yyyy-MM-dd). Si None, se usa la de hoy.

    Retorna:
      DataFrame de PySpark con el schema canonico + origin + load_date.
    """
    if spark is None:
        spark = SparkSession.builder.getOrCreate()
    if not raw_path:
        raise ValueError("raw_path es obligatorio")

    # 1-2) leer + homologar cada fuente
    homologados = {
        key: _HOMOLOGATORS[key](_read_source(spark, raw_path, key))
        for key in CLIENTES_FILES
    }

    # 3) union de las 3 fuentes (mismo schema garantizado por la homologacion)
    df_iter = iter(homologados.values())
    unificado = next(df_iter)
    for df in df_iter:
        unificado = unificado.unionByName(df)

    # 4) limpieza de staging
    stg = unificado.withColumn("email", lower(trim(col("email"))))
    for field in TEXT_FIELDS:
        stg = stg.withColumn(field, trim(col(field)))
    stg = stg.dropDuplicates(["customer_id"])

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
             .appName("normalize_clientes")
             .master("local[*]")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    df = normalize_clientes(spark, RAW_PATH, STAGING_OUTPUT_PATH, write=True)
    df.printSchema()
    print("Total filas:", df.count())
    df.groupBy("origin").count().show()
    spark.stop()
