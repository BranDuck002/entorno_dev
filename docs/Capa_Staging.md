# Capa STAGING

Primera capa del pipeline. Toma los archivos crudos heterogéneos (RAW), los
homologa a un esquema canónico en inglés por entidad, aplica limpieza
estructural, los valida con un *quality gate* y los persiste como Parquet. Como
paso final, materializa ese Parquet en DuckDB como tablas `staging.stg_*`, que
son el **contrato** que consume dbt.

Motor: **PySpark** (lectura, homologación, limpieza) + **DuckDB** (carga final).

---

## 1. Arquitectura y contrato

```
data/raw/*.{csv,txt,parquet}   →  PySpark  →  Parquet (staging)  →  DuckDB (staging.stg_*)
        RAW                       normalize_*        disco              contrato dbt
```

Principio (`docs/Decisiones_Arquitectura.md`): **"Portable by Contract"**. El
esquema de las tablas `staging.stg_*` es el único acoplamiento entre el bloque
PySpark y el bloque dbt. Mientras ese esquema se respete, dbt no depende de cómo
PySpark lo construyó (puede cambiar el motor de ingesta sin tocar dbt).

Dos validaciones independientes rodean la escritura:
- **PRE-escritura (imperativa):** `scripts/quality_checks.py` corre sobre el
  DataFrame antes de escribir. Un check `fail` lanza excepción y detiene el
  pipeline — el dato roto nunca llega a staging.
- **POST-escritura (declarativa):** los tests de `models/staging/sources.yml`
  en dbt validan las tablas ya cargadas.

---

## 2. Rutas de entrada (inputs)

Raíz: `RAW_PATH` (default `/workspace/data/raw`, local `data/raw/`).

| Entidad | Archivo(s) RAW | Formato | Lectura |
|---|---|---|---|
| clientes | `clientes_cdmx.csv`, `clientes_gdl_mty.csv`, `clientes_resto.parquet` | CSV + Parquet | 3 fuentes |
| productos | `catalogo_productos.csv` | CSV | 1 fuente |
| ordenes | `ordenes_2022_2023.parquet`, `ordenes_2024.parquet` | Parquet | 2 fuentes |
| devoluciones | `devoluciones.txt` | TXT pipe-delimited (`\|`) | 1 fuente |

Toda lectura pasa por `scripts/read_normalize.py`:
- Detección automática de encoding (`utf-8-sig` → `utf-8` → `cp1252` →
  `latin-1`) traducido al charset Java que entiende Spark.
- Normalización de headers (minúsculas, sin acentos vía NFKD, espacios/`/` → `_`).
- Soporta `.csv`, `.txt`, `.xlsx` (openpyxl) y `.parquet`.

---

## 3. Flujo del proceso

Orquestador: `scripts/entities_raw_to_staging.py`. Procesa las 4 entidades en
secuencia; cada una es un *step* con el patrón **normalizar → validar → escribir**:

```
Step 1: clientes      → normalize_clientes  → validate_entity → write_staging
Step 2: productos     → normalize_productos → validate_entity → write_staging
Step 3: ordenes       → normalize_ordenes   → validate_entity → write_staging
Step 4: devoluciones  → normalize_devolucio.→ validate_entity → write_staging
Step 5: spark.stop()  → load_staging_to_duckdb   (Parquet → DuckDB)
```

### Homologación por entidad

- **clientes** (`normalize_clientes.py`): cada fuente se mapea al esquema
  canónico con una función propia (`_homologate_cdmx/gdl_mty/resto`) que inyecta
  la columna `origin`. Se unen con `unionByName`. Limpieza: `email` lower+trim,
  trim de texto, dedup por `customer_id`. Caso especial: solo `resto` trae la
  extensión telefónica mezclada → se separa en `phone` + `phone_extension` por
  regex; en las otras dos `phone_extension` queda null (mismo esquema).

- **productos** (`normalize_productos.py`): SKU a solo dígitos; split de
  `categoria_subcategoria` por `" > "` en `category` + `subcategory`; precio
  limpio (`$`, comas, espacios) → `decimal(10,2)`, negativo/cero → null; peso
  limpio → `decimal(10,2)`. Ingesta puntual, sin partición.

- **ordenes** (`normalize_ordenes.py`): cada año se homologa aparte. En
  `2022_2023` se separa `canal_estatus` en `channel_raw` + `payment_status_raw`
  por regex y se fija `discount = 0` (no existe en ese origen). Se inyecta
  `source_file`. Union + dedup de duplicados exactos. **No** se deduplica por
  `order_id`: los reintentos son una regla de negocio que se resuelve en
  INTERMEDIATE (Regla 6).

- **devoluciones** (`normalize_devoluciones.py`): renombrado al esquema estándar,
  parseo de fecha, cast de tipos, y **clasificación de `return_category`**
  (Regla 3) por cascada de regex (`RETURN_REASON_PATTERNS`): primera coincidencia
  gana, default `OTRO`. Se preserva `return_reason_original` para auditoría.

Fechas: todas las entidades parsean con cascada `DATE_FORMATS` (6 formatos); lo
que no matchea queda null. Todas agregan `load_date` (fecha de escritura).

### Quality gate (`quality_checks.py`)

`validate_entity(df, entity)` corre checks `(nombre, condición, severidad)`:
- `fail` → lanza excepción, detiene el pipeline.
- `warn` → solo alerta.

Checks `fail` clave: PKs no nulas (`customer_id`, `order_id`+`customer_id`,
`return_id`+`order_id`), `origin` en dominio, `return_category` en dominio,
`sku` no vacío. Unicidad de PK se valida por entidad **excepto en ordenes**
(`_UNIQUE_KEY["ordenes"] = None`, por los reintentos).

---

## 4. Rutas de salida (outputs)

### 4.1 Parquet (escrito por PySpark)

Raíz: `STAGING_OUTPUT_PATH` (default `/workspace/data/warehouse/staging`).
Cada `write_staging` escribe en modo `overwrite`:

| Entidad | Ruta de salida | Partición |
|---|---|---|
| clientes | `{STAGING_OUTPUT_PATH}/clientes/origin=<fuente>/` | `origin` |
| productos | `{STAGING_OUTPUT_PATH}/productos/` | sin partición |
| ordenes | `{STAGING_OUTPUT_PATH}/ordenes/load_date=YYYY-MM-DD/` | `load_date` |
| devoluciones | `{STAGING_OUTPUT_PATH}/devoluciones/load_date=YYYY-MM-DD/` | `load_date` |

### 4.2 DuckDB (carga final, `staging_to_duckdb.py`)

`load_staging_to_duckdb()` crea el schema `staging` y, por cada entidad, ejecuta
`CREATE OR REPLACE TABLE staging.stg_* AS SELECT * FROM read_parquet(...)`:

- Particionado → glob recursivo `**/*.parquet` + `hive_partitioning=true`
  (recupera `origin` / `load_date` desde el nombre de carpeta).
- Sin partición (productos) → glob plano `*.parquet` + `hive_partitioning=false`.
- `CREATE OR REPLACE` = recarga completa (la capa no acumula entre corridas).
- Los globs se normalizan a `/` (DuckDB usa forward-slash incluso en Windows).

| Tabla DuckDB | Origen Parquet | Filas (grano) |
|---|---|---|
| `staging.stg_clientes` | `clientes/` | 1 por `customer_id` |
| `staging.stg_productos` | `productos/` | 1 por `sku` |
| `staging.stg_ordenes` | `ordenes/` | **varias** por `order_id` (reintentos) |
| `staging.stg_devoluciones` | `devoluciones/` | 1 por `return_id` |

Destino final: `DWH_PATH` = `/workspace/data/warehouse/mercado.duckdb` — el mismo
archivo que dbt abre vía `profiles.yml`.

### 4.3 Idempotencia y reproceso

La capa es **idempotente por recarga total**: dos mecanismos garantizan que volver a
correr el pipeline produce el mismo resultado, sin acumular ni duplicar.

- **Parquet**: cada `write_staging` usa `mode("overwrite")` → reemplaza la salida de
  la entidad, no la apila.
- **DuckDB**: `CREATE OR REPLACE TABLE staging.stg_*` → reconstruye la tabla desde
  cero en cada carga.

Esto cubre el requisito de **reprocesar ingestas**: ante un dato corregido en RAW o
un cambio de lógica, basta re-ejecutar `entities_raw_to_staging.py` — el estado
final es determinista y no depende de corridas previas.

### 4.4 Particionado: para qué sirve hoy (y qué NO hace todavía)

Importante ser precisos sobre el alcance real del particionado en el código actual.

**Para qué sirve hoy.** El particionado (`origin` en clientes, `load_date` en
ordenes/devoluciones) cumple tres funciones, ninguna de ellas es overwrite
selectivo:

1. **Organización Hive-style** en disco (`.../load_date=YYYY-MM-DD/`).
2. **Recuperación de la columna partición** al cargar a DuckDB
   (`read_parquet(..., hive_partitioning=true)` reconstruye `origin`/`load_date`).
3. **Pruning de lectura** (un motor puede saltarse particiones no relevantes).

**Qué NO hace todavía: reproceso/overwrite selectivo por partición.** La escritura es

```python
stg.write.mode("overwrite").partitionBy("load_date").parquet(dest)
```

y `mode("overwrite")` con `partitionBy` usa, por default, el modo
**estático** (`spark.sql.sources.partitionOverwriteMode=static`, que `build_spark`
no modifica). En modo estático Spark **borra el directorio completo de la entidad y
lo reescribe** — no solo la partición afectada. Sumado a que cada corrida asigna
`load_date = hoy` a **todas** las filas, el resultado es una **recarga total** con
una sola partición por corrida; no se acumulan múltiples `load_date` ni se puede
sobreescribir una fecha puntual dejando intactas las demás.

**Cómo se habilitaría el reproceso selectivo por `load_date`** (extensión futura,
no implementada): el particionado ya deja el terreno listo. Bastaría:

1. Activar overwrite dinámico:
   `spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")`.
2. Escribir **solo** el subconjunto de filas de la(s) partición(es) a reprocesar
   (p. ej. filtrar `load_date = '2024-05-01'` o recibir `load_date` como parámetro).

Con eso, `mode("overwrite")` reemplazaría únicamente las particiones presentes en el
DataFrame, dejando el resto del histórico intacto — el patrón correcto para corregir
una ingesta de una fecha específica sin recargar todo. El mismo principio aplica a
`origin` en clientes (reprocesar una sola región).

> Resumen: hoy el reproceso es **full-reload idempotente** (sección 4.3). El
> reproceso **selectivo por partición** es un punto de extensión que el diseño de
> particionado habilita, pero que requiere el cambio de código anterior.

---

## 5. Esquemas canónicos de salida

- **stg_clientes:** `customer_id`, `complete_name`, `email`, `gender`,
  `registration_date`, `state`, `municipality`, `phone`, `phone_extension`,
  `zip_code`, `is_active`, `origin`, `load_date`.
- **stg_productos:** `sku`, `product_name`, `category`, `subcategory`, `price`,
  `weight`, `supplier`, `description`, `available_stock`, `created_date`,
  `is_active`, `load_date`.
- **stg_ordenes:** `order_id`, `customer_id`, `sku_product`, `order_date`,
  `amount`, `discount`, `channel_raw`, `payment_status_raw`, `updated_at`,
  `source_file`, `load_date`.
- **stg_devoluciones:** `return_id`, `order_id`, `request_date`,
  `days_to_return`, `refund_amount`, `return_status`, `return_category`,
  `return_reason_original`, `additional_notes`, `load_date`.

---

## 6. Ejecución

```bash
python scripts/entities_raw_to_staging.py
```

Hace los 5 steps. Variables de entorno: `RAW_PATH`, `STAGING_OUTPUT_PATH`,
`DWH_PATH`. Al terminar, `mercado.duckdb` tiene el schema `staging` poblado y
listo para dbt.

Siguiente capa: [Capa_Intermediate.md](Capa_Intermediate.md).
