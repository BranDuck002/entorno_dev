# Pseudocódigo PySpark — Capa STAGING

> Documento a **nivel general**: describe el flujo y las instrucciones de cada
> paso, no el código completo. El código real vive en `scripts/` (un módulo por
> entidad). Detalle narrado en [Capa_Staging.md](Capa_Staging.md).

## Entorno de ejecución

| Herramienta | Versión | Notas |
|---|---|---|
| Python | 3.11 | Base del contenedor Docker |
| PySpark | 3.5.1 | `local[*]` dentro del contenedor |
| DuckDB | 1.0.0 | Warehouse local persistente |
| Java | OpenJDK 21 | Requerido por PySpark |

### Rutas (variables de entorno con default Docker)

| Variable | Default | Rol |
|---|---|---|
| `RAW_PATH` | `/workspace/data/raw` | Archivos originales (montados `:ro`) |
| `STAGING_OUTPUT_PATH` | `/workspace/data/warehouse/staging` | Parquet intermedio que escribe PySpark |
| `DWH_PATH` | `/workspace/data/warehouse/mercado.duckdb` | Warehouse final (mismo archivo que consume dbt) |

---

## Principios generales

- **RAW** = archivos originales heterogéneos (CSV, Parquet, TXT) en `RAW_PATH`.
- **STAGING** = limpieza **estructural**: encoding, headers, tipos, splits, nulos,
  duplicados exactos, homologación a un esquema canónico en inglés por entidad.
- **No se aplican reglas de negocio** aquí (salvo R3, la clasificación de la razón
  de devolución, que es limpieza de texto libre, no lógica de negocio numérica).
- Toda configuración (nombres de archivo, formatos de fecha, patrones regex,
  separadores) vive en constantes al inicio de cada módulo (único punto de cambio).
- **Output**: Parquet particionado → tablas `staging.stg_*` en `mercado.duckdb`.

---

## Arquitectura de módulos

Un módulo por entidad, más utilidades compartidas. El orquestador encadena todo.

```
scripts/
├── entities_raw_to_staging.py   # ORQUESTADOR (5 steps)
├── read_normalize.py            # lectura + encoding + normalización de headers
├── normalize_clientes.py        # homologación clientes (3 fuentes)
├── normalize_productos.py       # homologación catálogo
├── normalize_ordenes.py         # homologación órdenes (2 fuentes)
├── normalize_devoluciones.py    # homologación devoluciones (R3)
├── quality_checks.py            # quality gate PRE-escritura
└── staging_to_duckdb.py         # carga Parquet → DuckDB
```

Cada `normalize_*.py` expone dos funciones: `normalize_<entidad>(...)` (devuelve el
DataFrame homologado) y `write_staging(...)` (lo persiste como Parquet).

### Patrón del orquestador (`entities_raw_to_staging.py`)

Instrucciones, una pasada por entidad:

1. Construir `SparkSession` en `local[*]`.
2. Para cada entidad (clientes, productos, ordenes, devoluciones):
   1. **Normalizar** → DataFrame homologado (`normalize_<entidad>`).
   2. **Validar** → `validate_entity(df, entidad)` (quality gate; lanza excepción
      si un check `fail` falla → el dato roto nunca se escribe).
   3. **Escribir** → `write_staging(df, STAGING_OUTPUT_PATH)` (Parquet).
3. `spark.stop()` (libera Spark; la carga a DuckDB no lo necesita).
4. `load_staging_to_duckdb(STAGING_OUTPUT_PATH, DWH_PATH)` (Parquet → DuckDB).

---

## Lectura y normalización de headers (`read_normalize.py`)

Una sola función `read_normalize(file_path, spark=...)` que abstrae el formato:

- **Detección de encoding** (solo texto): prueba en orden `utf-8-sig` → `utf-8` →
  `cp1252` → `latin-1`; el primero que decodifica gana. Se traduce al charset Java
  que entiende Spark (`UTF-8`, `windows-1252`, `ISO-8859-1`).
- **Normalización de headers**: minúsculas → descomposición NFKD + quitar marcas
  (acentos: `á→a`, `ñ→n`) → espacios y `/` a `_` → quitar lo no alfanumérico →
  colapsar `_` repetidos.
- **Formato por extensión**: `.csv` (sep `,`), `.txt` (sep `|`), `.xlsx` (openpyxl,
  primera hoja), `.parquet` (nativo). Texto se lee con `inferSchema=True`.

---

## Homologación por entidad (instrucciones + esquema de salida)

### 1. Clientes (`normalize_clientes.py`) — 3 fuentes

Inputs: `clientes_cdmx.csv`, `clientes_gdl_mty.csv`, `clientes_resto.parquet`.

1. Leer cada fuente; mapearla al esquema canónico con su propio homologador,
   inyectando `origin` (`cdmx` / `gdl_mty` / `resto`).
2. Fechas: `cdmx`/`gdl_mty` parsean `registration_date` con cascada de 6 formatos;
   `resto` viene como epoch en segundos → `from_unixtime` → date.
3. Teléfono: **solo `resto`** trae la extensión mezclada → separar en `phone` +
   `phone_extension` por regex; en las otras dos `phone_extension` queda null
   (mismo esquema en las 3).
4. Unir con `unionByName`.
5. Limpieza: `email` lower+trim; trim de `complete_name`, `state`, `municipality`.
6. **Dedup por `customer_id`**.
7. Agregar `load_date`. Escribir **particionado por `origin`**.

**Esquema de salida** (`stg_clientes`): `customer_id`, `complete_name`, `email`,
`gender`, `registration_date`, `state`, `municipality`, `phone`, `phone_extension`,
`zip_code`, `is_active`, `origin`, `load_date`.

### 2. Productos (`normalize_productos.py`) — 1 fuente

Input: `catalogo_productos.csv`.

1. `sku` → solo dígitos (`trim` + quitar no-dígitos).
2. Split `categoria_subcategoria` por `" > "` → `category` + `subcategory`.
3. `price`: quitar `$`, comas, espacios → `decimal(10,2)`; `<= 0` → null.
4. `weight`: quitar todo lo no numérico → `decimal(10,2)`.
5. `created_date`: parsear `fecha_alta` con cascada de formatos.
6. Renombrar a inglés: `proveedor→supplier`, `descripcion→description`,
   `stock_disponible→available_stock`, `activo→is_active`.
7. Agregar `load_date`. Escribir **sin partición** (overwrite completo; ingesta
   puntual de catálogo).

**Esquema de salida** (`stg_productos`): `sku`, `product_name`, `category`,
`subcategory`, `price`, `weight`, `supplier`, `description`, `available_stock`,
`created_date`, `is_active`, `load_date`.

### 3. Órdenes (`normalize_ordenes.py`) — 2 fuentes

Inputs: `ordenes_2022_2023.parquet`, `ordenes_2024.parquet`.

1. Homologar cada año por separado al esquema canónico, inyectando `source_file`
   (`ordenes_2022_2023` / `ordenes_2024`).
   - **2022_2023**: separar `canal_estatus` → `channel_raw` + `payment_status_raw`
     por regex; **`discount = 0`** (no existe en ese origen); `sku_product` solo
     dígitos; parsear `order_date` y `updated_at`; limpiar `amount`.
   - **2024**: renombrar columnas al estándar (`orden_id→order_id`,
     `cliente_id→customer_id`, `producto_sku→sku_product`, `canal_venta→channel_raw`,
     `estatus_pago→payment_status_raw`, `fecha_compra→order_date`, `monto→amount`,
     `descuento_aplicado→discount`, `fecha_modificacion→updated_at`); `sku_product`
     solo dígitos; castear montos.
2. Unir con `unionByName`.
3. **Dedup de duplicados exactos** (`dropDuplicates()`). **NO** se deduplica por
   `order_id`: los reintentos son regla de negocio (Regla 6) → INTERMEDIATE.
4. Agregar `load_date`. Escribir **particionado por `load_date`**.

**Esquema de salida** (`stg_ordenes`): `order_id`, `customer_id`, `sku_product`,
`order_date`, `amount`, `discount`, `channel_raw`, `payment_status_raw`,
`updated_at`, `source_file`, `load_date`.

### 4. Devoluciones (`normalize_devoluciones.py`) — 1 fuente

Input: `devoluciones.txt` (pipe-delimited).

1. Renombrar al estándar: `devolucion_id→return_id`, `fecha_solicitud→request_date`,
   `dias_para_devolucion→days_to_return`, `monto_reembolso→refund_amount`,
   `estatus_devolucion→return_status`, `motivo_adicional→additional_notes`.
2. `request_date`: cascada de formatos. `days_to_return` → int. `refund_amount` →
   `decimal(12,2)`.
3. **Clasificación R3** (`return_category`): cascada de regex
   `RETURN_REASON_PATTERNS` sobre `razon_devolucion`; **primera coincidencia gana**,
   default `OTRO`. Categorías: `PRODUCTO_DAÑADO`, `TALLA_INCORRECTA`, `NO_LLEGO`,
   `ARREPENTIMIENTO`, `OTRO`. Conservar `return_reason_original` para auditoría.
4. Dedup de duplicados exactos. Agregar `load_date`. Escribir **particionado por
   `load_date`**.

**Esquema de salida** (`stg_devoluciones`): `return_id`, `order_id`, `request_date`,
`days_to_return`, `refund_amount`, `return_status`, `return_category`,
`return_reason_original`, `additional_notes`, `load_date`.

> Fechas en todas las entidades: cascada `DATE_FORMATS` (6 formatos); lo que no
> matchea queda null. Todas agregan `load_date` (fecha de escritura).

---

## Quality gate PRE-escritura (`quality_checks.py`)

Framework custom ligero (Opción 1 de [Decisiones_Arquitectura.md](Decisiones_Arquitectura.md);
la Opción 2, Great Expectations, queda documentada ahí como alternativa, no
implementada).

Instrucciones:

- `validate_entity(df, entidad)` corre una lista de checks
  `(nombre, condición_de_éxito, severidad)`:
  - `fail` → si alguna fila no cumple, lanza excepción y **detiene el pipeline**.
  - `warn` → solo alerta.
- Unicidad de PK se valida aparte por entidad, **excepto en ordenes**
  (`_UNIQUE_KEY["ordenes"] = None`, por los reintentos).

| Entidad | Checks `fail` clave | Unicidad PK |
|---|---|---|
| clientes | `customer_id` not null; `origin` en `{cdmx, gdl_mty, resto}` | `customer_id` |
| productos | `sku` not null y no vacío | `sku` |
| ordenes | `order_id` not null; `customer_id` not null | — (reintentos) |
| devoluciones | `return_id` not null; `order_id` not null; `return_category` en dominio | `return_id` |

(Checks `warn` adicionales: formato de email, fechas no futuras, precio positivo,
montos no negativos, sku solo dígitos, etc.)

---

## Carga a DuckDB (`staging_to_duckdb.py`)

`load_staging_to_duckdb(staging_path, dwh_path)`:

1. `CREATE SCHEMA IF NOT EXISTS staging`.
2. Por cada entidad, construir el glob de Parquet y materializar la tabla:

```sql
CREATE OR REPLACE TABLE staging.stg_<entidad> AS
SELECT * FROM read_parquet('<glob>', hive_partitioning=<true|false>);
```

| Tabla | Origen | Glob | hive_partitioning |
|---|---|---|---|
| `stg_clientes` | `clientes/` | `**/*.parquet` | `true` (recupera `origin`) |
| `stg_productos` | `productos/` | `*.parquet` | `false` (sin partición) |
| `stg_ordenes` | `ordenes/` | `**/*.parquet` | `true` (recupera `load_date`) |
| `stg_devoluciones` | `devoluciones/` | `**/*.parquet` | `true` (recupera `load_date`) |

- `CREATE OR REPLACE` = recarga completa (la capa no acumula entre corridas).
- Los globs se normalizan a `/` (DuckDB usa forward-slash incluso en Windows).
- Destino: `mercado.duckdb`, el mismo archivo que abre dbt vía `profiles.yml`.

---

## Ejecución (dentro del contenedor Docker)

El staging corre **dentro del contenedor** `mercado_analytics` (definido en
`Dockerfile` + `docker-compose.yml`), el mismo entorno reproducible que usa dbt.

### Qué provee el entorno

- **Imagen** (`Dockerfile`): `python:3.11-slim` + **OpenJDK 21** (requerido por
  PySpark) + dependencias de `requirements.txt`. `JAVA_HOME` y `PATH` ya quedan
  configurados para que Spark encuentre Java.
- **Volúmenes** (`docker-compose.yml`): `./data/raw → /workspace/data/raw` en
  **solo lectura** (`:ro`, RAW intocable), y `./data/warehouse → /workspace/data/warehouse`
  en lectura/escritura → ahí PySpark deja el Parquet de staging y el
  `mercado.duckdb`, **persistidos en el host**.
- **Entorno**: `PYTHONPATH=/workspace` (permite importar los módulos de `scripts/`),
  `working_dir=/workspace`. Los defaults `RAW_PATH`/`STAGING_OUTPUT_PATH`/`DWH_PATH`
  coinciden con estas rutas montadas.

### Pasos

```bash
# 1. (Primera vez) construir la imagen — ~5-10 min
docker compose build

# 2. Levantar el contenedor (deja Jupyter Lab en http://localhost:8888)
docker compose up

# 3. En otra terminal, abrir shell dentro del contenedor
docker compose exec workspace bash

# 4. Ejecutar el pipeline de staging (los 5 steps)
cd /workspace
python scripts/entities_raw_to_staging.py
```

Al terminar, `data/warehouse/mercado.duckdb` (persistente en el host) tiene el
schema `staging` poblado y listo para dbt. Continuar con el pseudocódigo dbt.

---

## Flujo completo

```
RAW (7 archivos)                read_normalize        normalize_*         quality gate        write_staging
clientes_cdmx.csv         ┐                                                                   (Parquet
clientes_gdl_mty.csv      ├─► encoding + headers ─► homologación a    ─► validate_entity ─►   particionado)
clientes_resto.parquet    │      normalizados        esquema canónico    (FAIL detiene)            │
catalogo_productos.csv    │                                                                        ▼
ordenes_2022_2023.parquet │                                              data/warehouse/staging/<entidad>/
ordenes_2024.parquet      │                                                                        │
devoluciones.txt          ┘                                                                        ▼
                                                                          load_staging_to_duckdb
                                                                          (read_parquet + hive)
                                                                                   │
                                                                                   ▼
                                                          mercado.duckdb · schema staging
                                                          stg_clientes | stg_productos
                                                          stg_ordenes  | stg_devoluciones
                                                                                   │ dbt source()
                                                                                   ▼
                                                          INTERMEDIATE + MARTS (ver pseudocódigo dbt)
```

Siguiente: [Pseudocodigo_Intermediate_Marts_dbt.md](Pseudocodigo_Intermediate_Marts_dbt.md).
