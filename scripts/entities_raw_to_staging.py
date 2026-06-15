# =============================================================================
# entities_raw_to_staging.py
#
# Orquestador del pipeline RAW -> STAGING por entidad.
# Cada entidad es un "step" implementado en su propio modulo dentro de scripts/.
#
#   Step 1: clientes   -> normalize_clientes.normalize_clientes
#   Step 2: productos  -> normalize_productos.normalize_productos
#   Step 3: ordenes    -> normalize_ordenes.normalize_ordenes
#   Step 4: devoluciones -> normalize_devoluciones.normalize_devoluciones
#
# Rutas configurables por variable de entorno (defaults = entorno Docker del doc):
#   RAW_PATH             (default: /workspace/data/raw)
#   STAGING_OUTPUT_PATH  (default: /workspace/data/warehouse/staging)
#
# Ejecucion:
#   python entities_raw_to_staging.py
# =============================================================================

import os
import sys

from pyspark.sql import SparkSession

# Asegurar que el directorio scripts/ este en el path para importar los modulos
# de cada step (normalize_clientes, read_normalize, ...).
SCRIPTS_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPTS_DIR not in sys.path:
    sys.path.append(SCRIPTS_DIR)

from normalize_clientes import normalize_clientes, write_staging as write_clientes
from normalize_productos import normalize_productos, write_staging as write_productos
from normalize_ordenes import normalize_ordenes, write_staging as write_ordenes
from normalize_devoluciones import normalize_devoluciones, write_staging as write_devoluciones
from quality_checks import validate_entity
from staging_to_duckdb import load_staging_to_duckdb


# ============================================================
# CONFIGURACION DE RUTAS
# ============================================================
RAW_PATH = os.environ.get("RAW_PATH", "/workspace/data/raw")
STAGING_OUTPUT_PATH = os.environ.get(
    "STAGING_OUTPUT_PATH", "/workspace/data/warehouse/staging"
)
# Warehouse DuckDB destino (mismo archivo que consume dbt via profiles.yml).
DWH_PATH = os.environ.get(
    "DWH_PATH", "/workspace/data/warehouse/mercado.duckdb"
)


def build_spark() -> SparkSession:
    spark = (SparkSession.builder
             .appName("MercadoAnalytics-RawToStaging")
             .master("local[*]")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def main():
    spark = build_spark()
    print(f"RAW_PATH            = {RAW_PATH}")
    print(f"STAGING_OUTPUT_PATH = {STAGING_OUTPUT_PATH}")

    # Cada step: normalizar (solo DataFrame) -> quality gate -> escribir.
    # El gate (validate_entity) lanza Exception ante un check FAIL, de modo que
    # ningun dato roto llega a la capa staging.

    # ----- Step 1: clientes -----
    print("\n=== Step 1: clientes ===")
    stg_clientes = normalize_clientes(spark, raw_path=RAW_PATH)
    validate_entity(stg_clientes, "clientes")
    write_clientes(stg_clientes, STAGING_OUTPUT_PATH)
    stg_clientes.printSchema()
    print("clientes filas:", stg_clientes.count())

    # ----- Step 2: productos -----
    print("\n=== Step 2: productos ===")
    stg_productos = normalize_productos(spark, raw_path=RAW_PATH)
    validate_entity(stg_productos, "productos")
    write_productos(stg_productos, STAGING_OUTPUT_PATH)
    stg_productos.printSchema()
    print("productos filas:", stg_productos.count())

    # ----- Step 3: ordenes -----
    print("\n=== Step 3: ordenes ===")
    stg_ordenes = normalize_ordenes(spark, raw_path=RAW_PATH)
    validate_entity(stg_ordenes, "ordenes")
    write_ordenes(stg_ordenes, STAGING_OUTPUT_PATH)
    stg_ordenes.printSchema()
    print("ordenes filas:", stg_ordenes.count())

    # ----- Step 4: devoluciones -----
    print("\n=== Step 4: devoluciones ===")
    stg_devoluciones = normalize_devoluciones(spark, raw_path=RAW_PATH)
    validate_entity(stg_devoluciones, "devoluciones")
    write_devoluciones(stg_devoluciones, STAGING_OUTPUT_PATH)
    stg_devoluciones.printSchema()
    print("devoluciones filas:", stg_devoluciones.count())

    # ----- Step 5: carga a DuckDB -----
    # Una vez que las 4 entidades pasaron el quality gate y se escribieron como
    # parquet en STAGING_OUTPUT_PATH, se materializan en mercado.duckdb como
    # staging.stg_* (contrato que consume dbt). Spark se detiene antes para
    # liberar recursos; la carga es solo DuckDB leyendo parquet.
    spark.stop()

    print("\n=== Step 5: carga staging -> DuckDB ===")
    load_staging_to_duckdb(STAGING_OUTPUT_PATH, DWH_PATH)


if __name__ == "__main__":
    main()
