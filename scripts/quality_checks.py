# =============================================================================
# quality_checks.py
#
# Quality gate PRE-escritura para la capa STAGING.
# Adaptacion basica (no rigurosa) del framework custom run_quality_checks
# de docs/Pseudocodigo_Staging_PySpark.md (seccion 6, Opcion 1).
#
# Idea:
#   - Se valida el DataFrame staged ANTES de escribir el parquet.
#   - Si algun check critico (severidad "fail") falla -> se lanza excepcion y el
#     pipeline se detiene: el dato malo nunca llega a staging.
#   - Los checks "warn" solo alertan, no detienen.
#
# Cada check = (nombre, condicion_de_exito: Column, severidad: "fail"|"warn").
#   failures = filas que NO cumplen la condicion.
#
# Uso (desde entities_raw_to_staging.py):
#     from quality_checks import validate_entity
#     validate_entity(stg_clientes, "clientes")   # imprime y lanza si FAIL
#
# Requiere: pyspark.
# =============================================================================

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, length, current_date


# ============================================================
# CONFIGURACION (unico punto de cambio)
# ============================================================
EMAIL_REGEX = r"^[^@]+@[^@]+\.[^@]+$"
CLIENTES_ORIGINS = ["cdmx", "gdl_mty", "resto"]
RETURN_CATEGORIES = ["PRODUCTO_DAÑADO", "TALLA_INCORRECTA", "NO_LLEGO",
                     "ARREPENTIMIENTO", "OTRO"]

# Columna PK para el check de unicidad por entidad (None = no se valida).
# ordenes: NO se valida unicidad de order_id (reintentos -> regla de negocio
# que se resuelve en la capa INTERMEDIATE).
_UNIQUE_KEY = {
    "clientes": "customer_id",
    "productos": "sku",
    "ordenes": None,
    "devoluciones": "return_id",
}


# ============================================================
# CHECKS POR ENTIDAD (basicos)
# Solo lo minimo: PKs no nulas, dominios y rangos clave.
# ============================================================
def _checks_clientes():
    return [
        ("customer_id_not_null", col("customer_id").isNotNull(), "fail"),
        ("origin_valid", col("origin").isin(CLIENTES_ORIGINS), "fail"),
        ("email_format", col("email").rlike(EMAIL_REGEX) | col("email").isNull(), "warn"),
        ("registration_date_not_future",
         col("registration_date").isNull() | (col("registration_date") <= current_date()), "warn"),
    ]


def _checks_productos():
    return [
        ("sku_not_null", col("sku").isNotNull() & (length(col("sku")) > 0), "fail"),
        ("sku_only_digits", col("sku").rlike(r"^\d+$") | col("sku").isNull(), "warn"),
        ("price_positive", (col("price") > 0) | col("price").isNull(), "warn"),
        ("category_not_null", col("category").isNotNull(), "warn"),
    ]


def _checks_ordenes():
    return [
        ("order_id_not_null", col("order_id").isNotNull(), "fail"),
        ("customer_id_not_null", col("customer_id").isNotNull(), "fail"),
        ("sku_product_not_null",
         col("sku_product").isNotNull() & (length(col("sku_product")) > 0), "warn"),
        ("order_date_not_null", col("order_date").isNotNull(), "warn"),
        ("amount_positive", (col("amount") > 0) | col("amount").isNull(), "warn"),
        ("discount_non_negative", (col("discount") >= 0) | col("discount").isNull(), "warn"),
    ]


def _checks_devoluciones():
    return [
        ("return_id_not_null", col("return_id").isNotNull(), "fail"),
        ("order_id_not_null", col("order_id").isNotNull(), "fail"),
        ("return_category_valid", col("return_category").isin(RETURN_CATEGORIES), "fail"),
        ("refund_amount_non_negative",
         (col("refund_amount") >= 0) | col("refund_amount").isNull(), "warn"),
    ]


_CHECKS = {
    "clientes": _checks_clientes,
    "productos": _checks_productos,
    "ordenes": _checks_ordenes,
    "devoluciones": _checks_devoluciones,
}


# ============================================================
# FRAMEWORK
# ============================================================
def run_quality_checks(df: DataFrame, table_name: str, checks) -> list:
    """Ejecuta una lista de checks y reporta resultados (PASS/WARN/FAIL)."""
    results = []
    total = df.count()
    for name, condition, severity in checks:
        failures = df.filter(~condition).count()
        pct = (failures / total * 100) if total > 0 else 0
        status = "PASS" if failures == 0 else ("WARN" if severity == "warn" else "FAIL")
        results.append({
            "table": table_name, "check": name, "failures": failures,
            "total": total, "pct_failures": round(pct, 2), "status": status,
        })
        print(f"  [{status}] {table_name}.{name}: {failures}/{total} ({pct:.2f}%)")
    return results


def _check_unique(df: DataFrame, table_name: str, key: str) -> list:
    """Check de unicidad de PK (separado por eficiencia)."""
    if key is None:
        return []
    dups = df.groupBy(key).count().filter(col("count") > 1)
    n = dups.count()
    status = "PASS" if n == 0 else "FAIL"
    print(f"  [{status}] {table_name}.{key}_unique: {n} valores duplicados")
    return [{"table": table_name, "check": f"{key}_unique", "failures": n,
             "total": None, "pct_failures": None, "status": status}]


def validate_entity(df: DataFrame, entity: str, raise_on_fail: bool = True) -> list:
    """
    Corre el quality gate de una entidad de staging.

    Parametros:
      entity        : "clientes" | "productos" | "ordenes" | "devoluciones".
      raise_on_fail : si True (default), lanza Exception ante cualquier check FAIL.

    Retorna la lista de resultados. Lanza Exception si hay FAIL y raise_on_fail.
    """
    if entity not in _CHECKS:
        raise ValueError(f"entidad desconocida: {entity}")

    print(f"--- Quality gate: {entity} ---")
    results = run_quality_checks(df, entity, _CHECKS[entity]())
    results += _check_unique(df, entity, _UNIQUE_KEY[entity])

    fails = [r for r in results if r["status"] == "FAIL"]
    if fails and raise_on_fail:
        nombres = ", ".join(r["check"] for r in fails)
        raise Exception(f"Quality gate FAILED para '{entity}': {nombres}")
    return results
