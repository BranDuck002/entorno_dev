# Decisiones de Arquitectura — Pipeline Analítico Mercado

> Documentación detallada por capa (input → proceso → output):
> - [Capa_Staging.md](Capa_Staging.md) — RAW → PySpark → Parquet → DuckDB `staging.stg_*`
> - [Capa_Intermediate.md](Capa_Intermediate.md) — `staging.stg_*` → dbt views `intermediate.int_*`
> - [Capa_Marts.md](Capa_Marts.md) — `int_*` + seeds → dbt tables `marts.mart_*`
>
> Índice general del proyecto: [README.md](README.md).

## Stack Tecnológico

| Herramienta | Versión | Rol en el pipeline |
|---|---|---|
| Python | 3.11 | Runtime general (EDA, scripts de ingesta) |
| PySpark | 3.5.1 | Motor de limpieza estructural (STAGING) |
| DuckDB | 1.0.0 | Data Warehouse local |
| dbt-core | 1.8.4 | Modelado, tests, documentación |
| dbt-duckdb | 1.8.1 | Adapter para DuckDB |
| Jupyter Lab | 4.2 | Notebooks de EDA |
| Docker | — | Entorno reproducible (contenedor único) |
| Great Expectations | 1.0.0 | *(Opcional)* Quality gate pre-escritura con Data Docs |

---

## Arquitectura Definida

```
┌────────────────────────────────────────────────────────────────────────┐
│ ENTORNO: Docker container (mercado_analytics)                          │
│ Acceso: http://localhost:8888 (Jupyter Lab)                            │
├────────────────────────────────────────────────────────────────────────┤
│                                                                        │
│  /workspace/data/raw/ (montado :ro)                                    │
│  ┌─────────────────────────────────────────────────┐                   │
│  │ RAW — Archivos originales sin tocar             │                   │
│  │ 7 archivos (CSV, Parquet, TXT)                  │                   │
│  └──────────────────────┬──────────────────────────┘                   │
│                         │ PySpark local[*] lee                         │
│                         ▼                                              │
│  /workspace/scripts/entities_raw_to_staging.py (orquestador)           │
│  ┌─────────────────────────────────────────────────┐                   │
│  │ STAGING — PySpark 3.5.1                         │                   │
│  │ Limpieza estructural + quality gate             │                   │
│  └──────────────────────┬──────────────────────────┘                   │
│                         │ Escribe Parquet → DuckDB                     │
│                         ▼                                              │
│  /workspace/data/warehouse/mercado.duckdb                              │
│  ┌─────────────────────────────────────────────────┐                   │
│  │ DuckDB 1.0 — Schema: staging                   │                   │
│  │ stg_clientes | stg_productos                    │                   │
│  │ stg_ordenes  | stg_devoluciones                 │                   │
│  └──────────────────────┬──────────────────────────┘                   │
│                         │ dbt source() + ref()                         │
│                         ▼                                              │
│  /workspace/dbt_project/mercado/                                       │
│  ┌─────────────────────────────────────────────────┐                   │
│  │ INTERMEDIATE — dbt (views, schema: intermediate)│                   │
│  │ Reglas de negocio, joins, dedup canónico        │                   │
│  ├─────────────────────────────────────────────────┤                   │
│  │ MARTS — dbt (tables, schema: marts)             │                   │
│  │ Tablas BI-ready, métricas agregadas             │                   │
│  └─────────────────────────────────────────────────┘                   │
│                                                                        │
└────────────────────────────────────────────────────────────────────────┘
```

### Contrato entre bloques

| Bloque | Input | Output | Motor |
|--------|-------|--------|-------|
| STAGING (PySpark) | Archivos en `/workspace/data/raw/` | Tablas en `staging.*` de DuckDB | PySpark local → Parquet → DuckDB |
| INTERMEDIATE/MARTS (dbt) | `source('staging', 'stg_*')` | Views/tables en `intermediate.*` y `marts.*` | dbt-duckdb sobre `mercado.duckdb` |

El contrato es **el schema de las tablas staging**. Si PySpark cambia internamente cómo limpia, mientras respete el schema de salida, dbt no se entera.

---

## Cómo se cumplen los objetivos

Mapeo directo de cada objetivo del negocio al mecanismo concreto que lo resuelve y
a la capa donde vive. El detalle de cada mecanismo está en los docs de capa.

### Objetivo 1 — Ingerir y limpiar todas las fuentes, sin importar su estado

La capa STAGING (PySpark) absorbe la heterogeneidad de las 7 fuentes y la
normaliza a 4 entidades con esquema canónico:

- **Lectura robusta** (`read_normalize.py`): detección automática de encoding
  (`utf-8-sig` → `utf-8` → `cp1252` → `latin-1`) y de formato (`.csv`, `.txt`,
  `.xlsx`, `.parquet`); normalización de headers (minúsculas, sin acentos vía
  NFKD, `espacios`/`/` → `_`). El dato entra aunque venga en codificación o
  cabecera inconsistente.
- **Homologación multi-fuente**: 3 esquemas de clientes (CSV + Parquet) se unifican
  con `unionByName`; 2 años de órdenes (Parquet) se homologan por separado y se
  unen; devoluciones llegan como TXT `|`-delimitado.
- **Limpieza estructural**: tipos, nulos, split de columnas combinadas
  (`canal_estatus`, `categoria > subcategoria`, teléfono + extensión), parseo de
  fechas en cascada de 6 formatos, limpieza de precios con `$`/comas.
- **Quality gate pre-escritura** (`quality_checks.py`): un check `fail` detiene el
  pipeline — el dato roto **nunca** llega a staging.

> Dónde: [Capa_Staging.md](Capa_Staging.md).

### Objetivo 2 — Estandarizar y enriquecer con las reglas de negocio

Una vez homologado el dato, dbt aplica las 7 reglas y enriquece cruzando entidades:

- **Estandarización**: esquema canónico en inglés por entidad (definido en
  STAGING); canal normalizado contra catálogo (R2), órdenes canónicas resolviendo
  reintentos (R6), validez de orden (R1).
- **Enriquecimiento**: órdenes × catálogo de productos (nombre, categoría, precio),
  devoluciones × orden (contexto + `days_to_return`), métricas por cliente
  (`avg_ticket`, recurrencia, actividad).
- **Reglas configurables, no hardcodeadas**: cada regla vive en `vars`
  (`dbt_project.yml`), un `seed` CSV o un macro — ver tabla
  *"Dónde vive cada regla"* abajo.

> Dónde: [Capa_Intermediate.md](Capa_Intermediate.md) (R1, R2, R6, R7) ·
> [Capa_Marts.md](Capa_Marts.md) (R4, R5) · R3 en STAGING.

### Objetivo 3 — Exponer tablas finales limpias y confiables para BI

La capa MARTS entrega el producto final, listo para conectar dashboards sin
transformaciones adicionales:

- **Materialización `table`** (no view): las marts se persisten físicamente →
  lectura rápida para BI, no recalculan en cada query.
- **Grano de negocio listo**: 1 fila por orden / cliente / devolución + un mart de
  agregados (`mart_sales_summary`), con dimensiones temporales ya derivadas
  (year/month/quarter/dow) para slicing inmediato.
- **Confiabilidad declarada**: `dbt test` post-escritura valida cada capa
  (`unique`, `not_null`, `accepted_values`, tests singulares de integridad). BI
  consume un schema (`marts`) ya validado.

> Dónde: [Capa_Marts.md](Capa_Marts.md).

### Objetivo 4 — Diseñada para absorber cambios

| Tipo de cambio | Cómo se absorbe | Qué se toca |
|---|---|---|
| **Nueva fuente** | Agregar `normalize_<fuente>.py` que mapee al esquema canónico + `unionByName`; dbt no se entera (contrato intacto) | 1 script + 1 step en el orquestador |
| **Regla que evoluciona** | Cambiar un valor en `vars` o un CSV de `seeds/`; override puntual en runtime (`dbt run --vars '{...}'`) | 1 línea de config, **0 SQL** |
| **Esquema que cambia** | El contrato `staging.stg_*` aísla los bloques: cambios internos de PySpark son invisibles a dbt; cambiar de motor (DuckDB→BigQuery) es cambiar el adapter en `profiles.yml` | config, no modelos |
| **Reprocesar ingestas** | Pipeline **idempotente por recarga total**: PySpark escribe en modo `overwrite`, DuckDB carga con `CREATE OR REPLACE`, dbt reconstruye con `dbt build`. Correr de nuevo = mismo resultado determinista, sin acumular ni duplicar | re-ejecutar el pipeline |

> Dónde: "Portabilidad y migración a nube" y "Patrón de diseño: Portable by
> Contract" (abajo); idempotencia en [Capa_Staging.md](Capa_Staging.md).

#### Nota sobre reproceso selectivo por partición (`load_date` / `origin`)

El reproceso **actual** es *full-reload* idempotente: cada corrida reescribe la
entidad completa. Conviene ser preciso sobre el particionado, porque hoy **no**
implementa overwrite selectivo:

- La escritura `stg.write.mode("overwrite").partitionBy("load_date")` usa el modo
  **estático** por default (`spark.sql.sources.partitionOverwriteMode=static`):
  borra el directorio completo de la entidad y lo reescribe, no solo la partición
  tocada. El particionado sirve hoy para organización Hive-style, recuperación de
  la columna partición en DuckDB y pruning de lectura — **no** para sobreescribir
  una fecha puntual.
- El diseño de particionado **habilita** el reproceso selectivo como extensión:
  activar `partitionOverwriteMode=dynamic` y escribir solo el subconjunto de la(s)
  partición(es) a corregir permitiría reemplazar una sola `load_date` (o un solo
  `origin`) sin tocar el resto del histórico.

Detalle y ejemplo de código en [Capa_Staging.md](Capa_Staging.md), sección 4.4.

---

## Justificación de PySpark en STAGING (toda la capa)

1. **Requisito obligatorio:** La spec exige PySpark y que se justifique su uso.
2. **Escalabilidad futura:** Motor unificado que soporta crecimiento de volumen sin cambio de código. Hoy corre en `local[*]` dentro de Docker; mañana en un cluster Dataproc/EMR.
3. **Transformaciones complejas:** RegEx sobre texto libre, split de columnas combinadas, unificación de 3 esquemas de clientes con tipos inconsistentes, parseo de fechas en múltiples formatos — más expresivo y testeable en PySpark que en Jinja+SQL.
4. **Consistencia:** Un solo motor para toda la limpieza estructural evita fragmentar la lógica en herramientas distintas.
5. **Quality gate nativo:** Los tests de calidad corren en PySpark pre-escritura. Si fallan, el dato malo nunca llega al DWH.

### Respuesta ante la objeción "¿PySpark para 4,500 productos?"
> Se usa PySpark como motor unificado de STAGING para garantizar escalabilidad horizontal y consistencia en las transformaciones de limpieza, independientemente del volumen actual de cada fuente. Además, el catálogo requiere split de categoría/subcategoría y parseo de precios con `$` y comas.

---

## Justificación de dbt + DuckDB en INTERMEDIATE y MARTS

- **dbt-duckdb 1.8** cubre tests, documentación, linaje y variables configurables para reglas de negocio.
- **DuckDB 1.0** es ligero, lee Parquet nativamente, soporta SQL analítico completo (window functions, CTEs, interval arithmetic).
- Las reglas de negocio viven en **variables dbt** (`dbt_project.yml`) y **seeds** (CSVs de configuración) — separación limpia de responsabilidades.
- La materialización está pre-configurada por capa en `dbt_project.yml`:
  - `staging`: view (solo lectura de lo que PySpark escribió)
  - `intermediate`: view (lógica reutilizable, bajo costo)
  - `marts`: table (tablas físicas optimizadas para BI)

### Variables de negocio configurables (desde `dbt_project.yml`)

```yaml
vars:
  plazo_devolucion_dias: 30          # Regla 1
  ventana_cliente_activo_meses: 12   # Regla 4
  umbral_recompra_dias: 7            # Regla 7
  min_ordenes_recurrencia: 2         # Regla 7
  estatus_pago_confirmado:           # Reglas 1 y 6
    - confirmado
    - confirmed
    - pagado
    - paid
  canales_validos:                   # Regla 2 (default OTRO fuera de esta lista)
    - MERCADOLIBRE
    - AMAZON
    - TIENDA_PROPIA
```

Cambiar un parámetro en runtime: `dbt run --vars '{"plazo_devolucion_dias": 15}'`

> Punto de cambio **canónico** de las `vars`: `dbt_project.yml`. `profiles.yml`
> mantiene un espejo parcial; ante discrepancia, manda `dbt_project.yml`.

---

## Separación de responsabilidades (clave para la evaluación)

| Capa | Hace | NO hace |
|------|------|---------|
| PySpark (STAGING) | Tipos, nulos, splits, nombres de columnas, duplicados exactos, RegEx clasificación, quality gate | Reglas de negocio |
| dbt (INTERMEDIATE) | Joins, dedup canónico, validez de orden, normalización canal, segmentación | Limpieza estructural |
| dbt (MARTS) | Tablas finales optimizadas para BI, dimensiones temporales, métricas agregadas | Transformaciones de limpieza |

### Dónde vive cada regla de negocio

| Regla | Capa | Mecanismo de configuración |
|-------|------|----------------------------|
| R1: Validez de orden | INTERMEDIATE | `var('plazo_devolucion_dias')` |
| R2: Canal normalizado | INTERMEDIATE | `seed_channel_mapping.csv` |
| R3: Razón devolución | STAGING (PySpark) | Dict `RETURN_REASON_PATTERNS` |
| R4: Cliente activo | MARTS | `seed_active_window.csv` + `var('ventana_cliente_activo_meses')` |
| R5: Segmentación valor | MARTS | `seed_value_thresholds.csv` + macro `classify_value()` |
| R6: Orden canónica | INTERMEDIATE | Macro `canonical_order_ranking()` |
| R7: Cliente recurrente | INTERMEDIATE | `var('umbral_recompra_dias')` + `var('min_ordenes_recurrencia')` |

---

## Estrategia de testing dual

| Punto de validación | Herramienta | Rol |
|---|---|---|
| Post-transformación, pre-escritura | PySpark (Opción 1 o 2, ver abajo) | **Quality gate**: detiene el pipeline si hay fallos críticos |
| Post-escritura, por capa | dbt test | **Validación declarativa**: unique, not_null, accepted_values, relationships |

No se duplican — cada uno valida en un punto distinto del pipeline.

### Pre-escritura: dos opciones

#### Opción 1: Framework custom `run_quality_checks`

Framework Python ligero que define checks como tuplas `(nombre, condición_PySpark, severidad)` y ejecuta un quality gate con criterio de parada (`FAIL` detiene, `WARN` documenta).

| Característica | Detalle |
|---|---|
| Dependencias | Ninguna extra (solo PySpark) |
| Reportes | Print en consola + Parquet para auditoría |
| Configurabilidad | Checks definidos en listas Python por tabla |
| Mantenibilidad | Framework custom — hay que mantenerlo |
| Setup | Inmediato, ya incluido en el script |
| Integridad referencial | Nativo con PySpark joins (`left_anti`) |

**Cuándo elegirla:** Priorizar velocidad de implementación. Suficiente para la evaluación.

#### Opción 2: Great Expectations (GX) con SparkDFExecutionEngine

Framework estándar de la industria para validación de datos. Valida DataFrames de PySpark directamente con `SparkDFExecutionEngine`, sin convertir a pandas.

| Característica | Detalle |
|---|---|
| Dependencias | `great_expectations==1.0.0` (~200MB en imagen Docker) |
| Reportes | **Data Docs**: HTML auto-generado con resultados visuales |
| Configurabilidad | Expectation Suites en JSON (versionables en Git) |
| Mantenibilidad | Framework estándar — 200+ expectations built-in |
| Setup | ~1-2 hrs (DataContext, datasource, suites, checkpoint) |
| Tolerancias | Built-in con `mostly` (ej: `mostly=0.95` tolera 5% de fallos) |
| Quality gate | Checkpoints nativos con actions (generar Data Docs, notificar, etc.) |

**Cuándo elegirla:** Se quiere demostrar DataOps maduro y generar documentación visual de calidad de datos.

#### Comparación directa

| Criterio | Opción 1 | Opción 2 |
|---|---|---|
| Tiempo de implementación | Bajo | Medio-alto |
| Impresión en evaluación | Demuestra que sabes validar | Demuestra DataOps maduro |
| Reportes visuales | No | Sí (Data Docs HTML) |
| Versionable | Checks en script Python | Suites en JSON + checkpoints en YAML |
| Producción real | Limitado | Escalable a múltiples pipelines |

> **Recomendación:** Implementar Opción 1 primero (garantiza el quality gate funcional). Si queda tiempo, migrar a Opción 2 como bonus — demuestra conocimiento de herramientas de DataOps y genera documentación visual que impresiona en la presentación.

---

## Portabilidad y migración a nube

### Argumento principal
> La arquitectura está diseñada en dos bloques desacoplados por contrato:
> 1. PySpark maneja la complejidad de limpieza y es agnóstico al destino — hoy escribe a DuckDB local, mañana a un cloud DWH sin cambiar una sola transformación.
> 2. dbt maneja la lógica de negocio en SQL estándar y es agnóstico al motor — cambiar de DuckDB a BigQuery es un cambio de adapter (`profiles.yml`), no de modelos.
>
> El contrato entre ambos bloques es una tabla limpia en el warehouse. Ese contrato no cambia con la infraestructura.

### Escenario de migración

| Capa | Local (hoy) | Nube (mañana) | ¿Qué cambia? |
|------|-------------|---------------|---------------|
| STAGING | PySpark `local[*]` en Docker → DuckDB | PySpark en Dataproc/EMR/Databricks → BigQuery | Target de escritura (1 línea de config) |
| INTERMEDIATE/MARTS | dbt-duckdb 1.8 → `mercado.duckdb` | dbt-bigquery → proyecto GCP | Adapter en `profiles.yml` |
| Tests | dbt test sobre DuckDB | dbt test sobre BigQuery | Nada — mismos `.yml` |

### Frase de defensa
> "PySpark + DuckDB local simula el entorno productivo (PySpark + BigQuery en GCP) con costo cero. La migración es un cambio de configuración, no de código."

---

## Patrón de diseño: "Portable by Contract"

Cada capa define:
- **Input:** archivos crudos (PySpark) o tablas staging (dbt `source()`)
- **Output:** tablas con schema definido y documentado
- **Motor:** intercambiable sin tocar la lógica

Esto responde directamente a la spec sección 4.3:
- *"El diseño debe ser portable"*
- *"Debe poder absorber cambios sin modificaciones estructurales mayores"*

---

## Estructura física del entorno

```
entorno_dev/                          # Repo/entrega
├── data/
│   ├── raw/                          # 7 archivos originales (Docker :ro)
│   └── warehouse/
│       ├── staging/                  # Parquet intermedio escrito por PySpark
│       └── mercado.duckdb            # DWH generado (persistente)
├── docs/                             # Documentación del proyecto
│   ├── README.md                     # Índice general
│   ├── Decisiones_Arquitectura.md    # Este archivo
│   ├── Capa_Staging.md               # Capa 1 (PySpark → DuckDB)
│   ├── Capa_Intermediate.md          # Capa 2 (dbt views)
│   ├── Capa_Marts.md                 # Capa 3 (dbt tables)
│   └── ...                           # Contexto, specs, reglas, pseudocódigo
├── notebooks/                        # EDA (Jupyter Lab en :8888)
├── scripts/                          # Pipeline de STAGING (PySpark)
│   ├── entities_raw_to_staging.py    # Orquestador (5 steps)
│   ├── read_normalize.py             # Lectura + detección de encoding
│   ├── normalize_clientes.py         # Homologación clientes (3 fuentes)
│   ├── normalize_productos.py        # Homologación catálogo
│   ├── normalize_ordenes.py          # Homologación órdenes (2 fuentes)
│   ├── normalize_devoluciones.py     # Homologación devoluciones (R3)
│   ├── quality_checks.py             # Quality gate pre-escritura
│   └── staging_to_duckdb.py          # Carga Parquet → DuckDB
├── sql/                              # DDL/DQL adicional
├── dbt_project/mercado/              # Proyecto dbt pre-inicializado
│   ├── dbt_project.yml              # Variables de negocio (canónico)
│   ├── seeds/                        # Tablas de configuración (R2, R4, R5)
│   ├── macros/                       # Lógica encapsulada
│   ├── models/
│   │   ├── staging/sources.yml       # Apunta a tablas PySpark
│   │   ├── intermediate/             # Views: reglas de negocio
│   │   └── marts/                    # Tables: BI-ready
│   └── tests/                        # Tests singulares
├── Dockerfile                        # Imagen con todo instalado
├── docker-compose.yml                # Levanta el entorno
├── profiles.yml                      # Conexión DuckDB (espejo parcial de vars)
└── requirements.txt                  # Dependencias Python fijas
```

### Reproducibilidad (para el evaluador)

```bash
# 1. Copiar datasets a data/raw/
# 2. Construir imagen (solo primera vez, ~5-10 min)
docker compose build

# 3. Levantar entorno
docker compose up

# 4. En otra terminal:
docker compose exec workspace bash
cd /workspace && python scripts/entities_raw_to_staging.py
cd /workspace/dbt_project/mercado && dbt deps && dbt seed && dbt run && dbt test
```
