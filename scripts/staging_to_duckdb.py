# =============================================================================
# staging_to_duckdb.py
#
# Carga de la capa STAGING (parquet escrito por PySpark) a DuckDB.
#
# Adapta la seccion 5 ("Escritura a DuckDB") de
# docs/Pseudocodigo_Staging_PySpark.md al patron de este proyecto:
#   - PySpark ya escribio cada entidad como parquet particionado en
#     {STAGING_OUTPUT_PATH}/{entidad}/ (ver normalize_*.py / write_staging).
#   - Este modulo SOLO carga esos parquet a DuckDB creando el schema `staging`
#     y las tablas staging.stg_* que consume dbt via source().
#
# Contrato (Decisiones_Arquitectura.md): PySpark -> Parquet -> DuckDB. El schema
# de las tablas staging.* es el contrato con dbt; este loader no transforma nada,
# solo materializa el parquet como tabla.
#
# Particionado por entidad (Hive-style) y como se recupera la columna particion:
#   clientes      -> particion por origin     -> hive_partitioning=true (recupera origin)
#   productos     -> sin particion            -> hive_partitioning=false
#   ordenes       -> particion por load_date  -> hive_partitioning=true (recupera load_date)
#   devoluciones  -> particion por load_date  -> hive_partitioning=true (recupera load_date)
#
# Uso como modulo (paso del orquestador):
#     from staging_to_duckdb import load_staging_to_duckdb
#     load_staging_to_duckdb(STAGING_OUTPUT_PATH)            # usa DWH_PATH default
#     load_staging_to_duckdb(STAGING_OUTPUT_PATH, DWH_PATH)  # ruta DuckDB explicita
#
# Requiere: duckdb (pip install duckdb==1.0.0)
# =============================================================================

import os

import duckdb


# ============================================================
# CONFIGURACION (unico punto de cambio)
# ============================================================
# Ruta del warehouse DuckDB (misma que usa dbt via profiles.yml).
DWH_PATH = os.environ.get(
    "DWH_PATH", "/workspace/data/warehouse/mercado.duckdb"
)

# Schema destino dentro de DuckDB (alineado con dbt_project.yml: +schema: staging).
STAGING_SCHEMA = "staging"

# Mapeo: tabla destino -> (subdirectorio de la entidad, esta_particionado).
# El subdirectorio coincide con el destino que usa write_staging en cada
# normalize_*.py: {STAGING_OUTPUT_PATH}/{entidad}.
_STAGING_TABLES = {
    "stg_clientes":     ("clientes",     True),   # particion: origin
    "stg_productos":    ("productos",    False),  # sin particion
    "stg_ordenes":      ("ordenes",      True),   # particion: load_date
    "stg_devoluciones": ("devoluciones", True),   # particion: load_date
}


# ============================================================
# HELPERS
# ============================================================
def _parquet_glob(staging_path: str, subdir: str, partitioned: bool) -> str:
    """Construye el glob de parquet para una entidad.

    Particionado -> recursivo ({base}/**/*.parquet) para abarcar los
    subdirectorios de particion (origin=.. / load_date=..).
    Sin particion -> plano ({base}/*.parquet).
    Se normaliza a "/" porque DuckDB usa forward-slash en los path de glob,
    incluso en Windows.
    """
    base = os.path.join(staging_path, subdir)
    pattern = os.path.join(base, "**", "*.parquet") if partitioned \
        else os.path.join(base, "*.parquet")
    return pattern.replace("\\", "/")


# ============================================================
# FUNCION PUBLICA (entrypoint del step)
# ============================================================
def load_staging_to_duckdb(staging_path: str,
                           dwh_path: str = DWH_PATH,
                           schema: str = STAGING_SCHEMA) -> dict:
    """Carga las tablas staging.stg_* en DuckDB desde el parquet de staging.

    Parametros:
      staging_path : carpeta raiz de la capa staging (la misma
                     STAGING_OUTPUT_PATH que usa el orquestador).
      dwh_path     : ruta del archivo mercado.duckdb.
      schema       : schema destino (default "staging").

    Retorna:
      dict {tabla: filas} con el conteo cargado por tabla.
    """
    if not staging_path:
        raise ValueError("staging_path es obligatorio")

    print(f"[duckdb] warehouse = {dwh_path}")
    print(f"[duckdb] staging   = {staging_path}")

    con = duckdb.connect(dwh_path)
    counts = {}
    try:
        # Schema destino (idempotente).
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")

        for table, (subdir, partitioned) in _STAGING_TABLES.items():
            glob = _parquet_glob(staging_path, subdir, partitioned)
            hive = "true" if partitioned else "false"

            # CREATE OR REPLACE: recarga completa de la tabla staging en cada
            # corrida (la capa staging se reconstruye, no se acumula).
            con.execute(
                f"CREATE OR REPLACE TABLE {schema}.{table} AS "
                f"SELECT * FROM read_parquet('{glob}', hive_partitioning={hive})"
            )
            n = con.execute(
                f"SELECT COUNT(*) FROM {schema}.{table}"
            ).fetchone()[0]
            counts[table] = n
            print(f"[duckdb] {schema}.{table}: {n:,} filas  (<- {glob})")
    finally:
        con.close()

    return counts


# Permite ejecutar la carga de forma aislada para pruebas rapidas.
if __name__ == "__main__":
    STAGING_OUTPUT_PATH = os.environ.get(
        "STAGING_OUTPUT_PATH", "/workspace/data/warehouse/staging"
    )
    load_staging_to_duckdb(STAGING_OUTPUT_PATH, DWH_PATH)
