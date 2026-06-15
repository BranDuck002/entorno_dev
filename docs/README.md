# Pipeline Analítico Mercado

Pipeline de datos por capas que toma 7 archivos crudos heterogéneos (CSV, Parquet,
TXT), los homologa a un esquema canónico, aplica 7 reglas de negocio y entrega
tablas BI-ready listas para dashboards.

```
RAW (7 archivos)  →  PySpark  →  DuckDB staging.stg_*  →  dbt intermediate.int_*  →  dbt marts.mart_*  →  BI
   data/raw/         limpieza        contrato                reglas de negocio          tablas finales
```

---

## Arquitectura en dos bloques

El pipeline está desacoplado en dos bloques unidos por un **contrato**: el esquema
de las tablas `staging.stg_*`. Mientras ese esquema se respete, cada bloque puede
evolucionar (incluso migrar a la nube) sin tocar al otro.

| Bloque | Motor | Input | Output |
|---|---|---|---|
| STAGING | PySpark 3.5.1 + DuckDB | `data/raw/*.{csv,txt,parquet}` | `staging.stg_*` en `mercado.duckdb` |
| INTERMEDIATE + MARTS | dbt-duckdb 1.8 | `source('staging', 'stg_*')` | `intermediate.int_*` (views) y `marts.mart_*` (tables) |

Patrón de diseño: **"Portable by Contract"**. Detalle completo, justificación de
stack y estrategia de migración a nube en
[Decisiones_Arquitectura.md](Decisiones_Arquitectura.md).

---

## Capas

| Capa | Motor | Materialización | Schema | Documentación |
|---|---|---|---|---|
| Staging | PySpark → DuckDB | tabla (recarga total) | `staging` | [Capa_Staging.md](Capa_Staging.md) |
| Intermediate | dbt | view | `intermediate` | [Capa_Intermediate.md](Capa_Intermediate.md) |
| Marts | dbt | table | `marts` | [Capa_Marts.md](Capa_Marts.md) |

Cada doc de capa detalla el flujo completo: rutas de entrada → proceso → rutas de
salida, esquemas, reglas aplicadas y tests.

---

## Reglas de negocio

| Regla | Descripción | Capa | Mecanismo |
|---|---|---|---|
| R1 | Validez de orden (pago confirmado + sin devolución temprana) | INTERMEDIATE | `var('plazo_devolucion_dias')` |
| R2 | Canal normalizado (default `OTRO`) | INTERMEDIATE | `seed_channel_mapping.csv` |
| R3 | Clasificación de razón de devolución | STAGING | `RETURN_REASON_PATTERNS` (regex) |
| R4 | Cliente activo (ventana por región) | MARTS | `seed_active_window.csv` + `var(...)` |
| R5 | Segmentación de valor (por categoría) | MARTS | `seed_value_thresholds.csv` + macro `classify_value()` |
| R6 | Orden canónica (desempate de reintentos) | INTERMEDIATE | macro `canonical_order_ranking()` |
| R7 | Cliente recurrente | INTERMEDIATE | `var('umbral_recompra_dias')` + `var('min_ordenes_recurrencia')` |

Ningún umbral está hardcodeado: todo vive en `vars` (`dbt_project.yml`, punto de
cambio canónico) o en seeds. Reglas completas en
[3_Reglas_de_Negocio.md](3_Reglas_de_Negocio.md).

---

## Calidad de datos (testing dual)

Dos validaciones independientes en puntos distintos del pipeline (no se duplican):

- **Pre-escritura (imperativa):** `scripts/quality_checks.py` corre sobre el
  DataFrame antes de escribir. Un check `fail` detiene el pipeline — el dato roto
  nunca llega a staging.
- **Post-escritura (declarativa):** `dbt test` valida las tablas ya cargadas
  (`unique`, `not_null`, `accepted_values`, tests singulares).

---

## Cómo ejecutar

> Entorno reproducible vía Docker. Detalle en
> [README_entorno.md](../README_entorno.md).

```bash
# 1. Construir y levantar el entorno
docker compose build
docker compose up

# 2. En otra terminal, entrar al contenedor
docker compose exec workspace bash

# 3. STAGING (PySpark → DuckDB): RAW → staging.stg_*
cd /workspace && python scripts/entities_raw_to_staging.py

# 4. INTERMEDIATE + MARTS (dbt): staging → intermediate → marts
cd /workspace/dbt_project/mercado
dbt deps      # instala dbt_utils
dbt seed      # carga seeds de configuración al schema config
dbt run       # construye views (intermediate) y tables (marts)
dbt test      # valida todas las capas
# o, en un solo comando que respeta dependencias:
dbt build
```

Al terminar, `data/warehouse/mercado.duckdb` contiene los schemas `staging`,
`intermediate` y `marts`. BI conecta directo a `marts`.

---

## Estructura del proyecto

```
entorno_dev/
├── data/
│   ├── raw/                       # 7 archivos originales (montado :ro)
│   └── warehouse/
│       ├── staging/               # Parquet intermedio (PySpark)
│       └── mercado.duckdb         # DWH final (staging + intermediate + marts)
├── docs/                          # Esta documentación
├── notebooks/                     # EDA (Jupyter Lab :8888)
├── scripts/                       # Pipeline de STAGING (PySpark)
├── dbt_project/mercado/           # Proyecto dbt (intermediate + marts)
│   ├── dbt_project.yml            # vars de negocio (canónico)
│   ├── seeds/  macros/  models/  tests/
├── Dockerfile  docker-compose.yml
├── profiles.yml                   # Conexión DuckDB
└── requirements.txt
```

---

## Índice de documentación

**Arquitectura y capas**
- [Decisiones_Arquitectura.md](Decisiones_Arquitectura.md) — decisiones, stack, portabilidad
- [Capa_Staging.md](Capa_Staging.md) · [Capa_Intermediate.md](Capa_Intermediate.md) · [Capa_Marts.md](Capa_Marts.md)

**Contexto de la prueba**
- [1_Contexto_General_y_Objetivos.md](1_Contexto_General_y_Objetivos.md)
- [2_Especificaciones_Tecnicas_y_Stack_Tecnologico.md](2_Especificaciones_Tecnicas_y_Stack_Tecnologico.md)
- [3_Reglas_de_Negocio.md](3_Reglas_de_Negocio.md)
- [4_Puntos_a_Evaluar_y_Entregables_Deseables.md](4_Puntos_a_Evaluar_y_Entregables_Deseables.md)

**Pseudocódigo**
- [Pseudocodigo_Staging_PySpark.md](Pseudocodigo_Staging_PySpark.md)
- [Pseudocodigo_Intermediate_Marts_dbt.md](Pseudocodigo_Intermediate_Marts_dbt.md)
