# Pseudocódigo dbt — Capas INTERMEDIATE y MARTS

> Documento a **nivel general**: describe qué hace cada modelo, sus inputs/outputs
> y la regla que implementa, no el SQL completo. El código real vive en
> `dbt_project/mercado/`. Detalle narrado en
> [Capa_Intermediate.md](Capa_Intermediate.md) y [Capa_Marts.md](Capa_Marts.md).

## Entorno de ejecución

| Herramienta | Versión | Notas |
|---|---|---|
| dbt-core | 1.8.4 | Motor de transformación |
| dbt-duckdb | 1.8.1 | Adapter para DuckDB |
| DuckDB | 1.0.0 | Warehouse local |
| Python | 3.11 | Runtime del contenedor |

---

## Entorno Docker (cómo corre dbt)

dbt no se ejecuta en el host: corre **dentro del contenedor** `mercado_analytics`,
definido en `Dockerfile` + `docker-compose.yml`. Esto garantiza que el adapter, las
versiones y el perfil sean idénticos para cualquiera que reproduzca el proyecto.

### Qué prepara la imagen (`Dockerfile`)

- Base `python:3.11-slim` + **OpenJDK 21** (requerido por PySpark; mismo contenedor
  para staging y dbt).
- Instala dependencias Python desde `requirements.txt` (incluye `dbt-duckdb`).
- **Copia `profiles.yml` a `/root/.dbt/profiles.yml`** → el perfil dbt queda
  preconfigurado dentro de la imagen (no hay que crearlo ni correr `dbt init`).
- Crea el árbol `/workspace/...` y deja Jupyter Lab escuchando en `8888`.

### Qué monta el contenedor (`docker-compose.yml`)

| Volumen (host → contenedor) | Modo | Rol |
|---|---|---|
| `./data/raw → /workspace/data/raw` | `:ro` | RAW solo lectura |
| `./data/warehouse → /workspace/data/warehouse` | rw | **`mercado.duckdb` persiste en el host** |
| `./scripts → /workspace/scripts` | rw | Pipeline PySpark |
| `./dbt_project → /workspace/dbt_project` | rw | Proyecto dbt |
| `./notebooks`, `./sql` | rw | EDA / SQL auxiliar |

Variables de entorno del servicio:

- `PYTHONPATH=/workspace`
- `DBT_PROFILES_DIR=/root/.dbt` → dbt encuentra el perfil precopiado.
- `working_dir: /workspace`; puerto publicado `8888:8888` (Jupyter Lab).

> Como el warehouse vive en un volumen montado, lo que PySpark escribe en
> `mercado.duckdb` es exactamente lo que dbt lee: **mismo archivo, mismo contrato**.

### Levantar el entorno y abrir terminal

```bash
# 1. (Primera vez) construir la imagen — ~5-10 min
docker compose build

# 2. Levantar el contenedor (Jupyter Lab en http://localhost:8888, sin token)
docker compose up

# 3. En otra terminal, abrir shell dentro del contenedor
docker compose exec workspace bash
```

> El proyecto dbt ya está pre-inicializado en `/workspace/dbt_project/mercado/`.
> **No ejecutar `dbt init`** — el perfil y la estructura ya están listos.

### Ejecución de dbt (dentro del contenedor)

```bash
cd /workspace/dbt_project/mercado
dbt debug    # verifica conexión a mercado.duckdb (perfil en /root/.dbt)
dbt deps     # instala dbt_utils (packages.yml)
dbt seed     # carga los 3 seeds de configuración al schema config
dbt run      # construye intermediate (views) + marts (tables)
dbt test     # corre tests de todas las capas
dbt build    # alternativa: seed + run + test en orden de dependencias

# Documentación (servida en el puerto 8080 dentro del contenedor)
dbt docs generate && dbt docs serve --port 8080
```

> Orden de pipeline completo: primero el staging PySpark
> (`python scripts/entities_raw_to_staging.py`, ver
> [Pseudocodigo_Staging_PySpark.md](Pseudocodigo_Staging_PySpark.md)), luego dbt.

### Apagar

```bash
docker compose down            # detener sin borrar datos (warehouse persiste)
docker compose down --rmi all  # además liberar la imagen
```

---

## Estructura del proyecto dbt

```
dbt_project/mercado/
├── dbt_project.yml               # vars de negocio + materialización por capa
├── packages.yml                  # dbt_utils
│
├── seeds/                        # Tablas de configuración (CSV → schema config)
│   ├── seed_channel_mapping.csv      # R2: patrón → canal normalizado
│   ├── seed_value_thresholds.csv     # R5: umbrales por categoría
│   └── seed_active_window.csv        # R4: ventana de actividad por origin
│
├── macros/
│   ├── canonical_order.sql           # is_payment_confirmed() + canonical_order_ranking() (R1/R6)
│   └── classify_customer_value.sql   # classify_value() (R5)
│
├── models/
│   ├── staging/sources.yml       # CONTRATO: apunta a staging.stg_* (PySpark)
│   ├── intermediate/             # views (+schema: intermediate)
│   │   ├── int_orders_canonical.sql
│   │   ├── int_orders_valid.sql
│   │   ├── int_orders_enriched.sql
│   │   ├── int_returns_matched.sql
│   │   ├── int_customers_orders.sql
│   │   └── _int_models.yml
│   └── marts/                    # tables (+schema: marts)
│       ├── mart_orders.sql
│       ├── mart_customers.sql
│       ├── mart_returns.sql
│       ├── mart_sales_summary.sql
│       └── _mart_models.yml
│
└── tests/                        # tests singulares
    ├── assert_no_orphan_returns.sql
    └── assert_valid_orders_have_payment.sql
```

---

## Configuración

### `dbt_project.yml` — vars de negocio (punto de cambio canónico)

```yaml
vars:
  plazo_devolucion_dias: 30          # R1
  ventana_cliente_activo_meses: 12   # R4 (default; la real por origin viene del seed)
  umbral_recompra_dias: 7            # R7
  min_ordenes_recurrencia: 2         # R7
  estatus_pago_confirmado: ['confirmado', 'confirmed', 'pagado', 'paid']  # R1/R6
  canales_validos: ['MERCADOLIBRE', 'AMAZON', 'TIENDA_PROPIA']            # R2

models:
  mercado:
    staging:      { +materialized: view,  +schema: staging }
    intermediate: { +materialized: view,  +schema: intermediate }
    marts:        { +materialized: table, +schema: marts }
seeds:
  mercado: { +schema: config }
```

### `profiles.yml`

DuckDB apuntando a `mercado.duckdb` (mismo archivo que escribió PySpark). El
`Dockerfile` lo copia a `/root/.dbt/profiles.yml`; el contenedor además fija
`DBT_PROFILES_DIR=/root/.dbt`. No ejecutar `dbt init`.

```yaml
mercado:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: /workspace/data/warehouse/mercado.duckdb
      threads: 4
```

### Seeds (claves reales)

| Seed | Columnas | Regla |
|---|---|---|
| `seed_channel_mapping.csv` | `channel_raw_pattern`, `channel_normalized` | R2 |
| `seed_value_thresholds.csv` | `category`, `low_to_mid_threshold`, `mid_to_high_threshold` | R5 |
| `seed_active_window.csv` | `origin`, `active_window_months` | R4 |

---

## Sources — contrato con PySpark (`models/staging/sources.yml`)

Declara las tablas `staging.stg_*` que PySpark cargó en `mercado.duckdb`. Es el
**contrato**: mientras el schema se respete, dbt no depende de cómo se construyó.
Aquí viven los tests POST-escritura (declarativos).

Tests clave por fuente:
- `stg_clientes`: `customer_id` unique+not_null; `origin` accepted_values `{cdmx, gdl_mty, resto}`.
- `stg_productos`: `sku` unique+not_null.
- `stg_ordenes`: `order_id` **solo not_null** (NO unique: reintentos); `customer_id` not_null.
- `stg_devoluciones`: `return_id` unique+not_null; `order_id` not_null; `return_category` accepted_values.

---

## Macros

| Macro | Archivo | Qué encapsula |
|---|---|---|
| `is_payment_confirmed(status_col)` | `canonical_order.sql` | Booleano: el estatus crudo (lower+trim) está en `estatus_pago_confirmado`. R1/R6. |
| `canonical_order_ranking()` | `canonical_order.sql` | `row_number() over (partition by order_id order by ...)` con prioridad 1) confirmado, 2) `updated_at` reciente, 3) `amount` alto. R6. |
| `classify_value(avg_ticket, low, high)` | `classify_customer_value.sql` | Segmento `ALTO/MEDIO/BAJO/SIN_COMPRAS` según umbrales. R5. |

> Cambiar el criterio de desempate o de "pago confirmado" = tocar solo el macro,
> no los modelos.

---

## Capa INTERMEDIATE (views) — instrucciones por modelo

### `int_orders_canonical` — R6 (registro canónico)

- Input: `source(staging, stg_ordenes)` (varias filas por `order_id`).
- Aplicar `is_payment_confirmed(payment_status_raw)` → `is_confirmed`, y
  `canonical_order_ranking()` → `row_priority`.
- Conservar `row_priority = 1`.
- **Salida: 1 fila por `order_id`** + `is_confirmed`.

### `int_orders_valid` — R1 (validez)

- Inputs: `ref(int_orders_canonical)`, `source(staging, stg_devoluciones)`.
- CTE `early_returns`: `order_id` con `request_date <= order_date + plazo_devolucion_dias`.
- `is_valid_order` = `is_confirmed` **y** no hay devolución temprana.
- **No filtra filas** — agrega el flag (las inválidas siguen para emparejar
  devoluciones aguas abajo).

### `int_orders_enriched` — R2 (canal) + enriquecimiento

- Inputs: `ref(int_orders_valid)`, `ref(seed_channel_mapping)`,
  `source(staging, stg_productos)`.
- Canal: left join por `lower(trim(channel_raw)) = channel_raw_pattern`; sin match →
  `OTRO` (`sales_channel`).
- Producto: left join `sku_product = sku` → `product_name`, `category`,
  `subcategory`, `catalog_price`.
- `net_amount = amount - coalesce(discount, 0)`.
- Conserva **todas** las canónicas con sus flags. Es la **tabla ancha** base.

### `int_returns_matched` — devoluciones con contexto (insumo R3)

- Inputs: `source(staging, stg_devoluciones)`, `ref(int_orders_enriched)`.
- Left join por `order_id` → agrega `customer_id`, `order_date`, `order_amount`,
  `sales_channel`, `product_category`.
- Recalcula `days_to_return = datediff(order_date, request_date)` y marca
  `is_early_return`.
- Devolución sin orden → `customer_id` null = **huérfana** (la detecta un test).

### `int_customers_orders` — R4, R5, R7 (métricas por cliente)

- Input: `ref(int_orders_enriched)` filtrado a `is_valid_order = true`.
- Agrega por `customer_id`: `total_valid_orders`, `total_spent`, `avg_ticket`
  (insumo R5), `first_order_date`, `last_order_date`.
- `dominant_category`: categoría más comprada (insumo R5).
- `is_active_default` (R4 default): última orden dentro de
  `ventana_cliente_activo_meses` (la ventana real por origin se aplica en el mart).
- `is_recurring` (R7): `total_valid_orders >= min_ordenes_recurrencia` **y**
  `qualifying_gaps >= min_ordenes_recurrencia - 1`, con gaps = `lag(order_date)`.
- **Salida: 1 fila por `customer_id`.**

---

## Capa MARTS (tables) — instrucciones por modelo

### `mart_orders` — órdenes BI-ready

- Input: `ref(int_orders_enriched)`.
- Proyección: `amount → gross_amount`, expone `net_amount`, `sales_channel`,
  `payment_status`, `is_valid_order`, datos de producto.
- Dimensiones temporales de `order_date`: `order_year/month/quarter/day_of_week`.
- **1 fila por orden canónica.**

### `mart_customers` — clientes con segmentación (R4, R5, R7)

- Inputs: `source(staging, stg_clientes)`, `ref(int_customers_orders)`,
  `ref(seed_value_thresholds)`, `ref(seed_active_window)`.
- Left joins: clientes ← métricas (por `customer_id`) ← umbrales (por
  `dominant_category`) ← ventana (por `origin`).
- **R4**: `is_active` recalculado con la ventana real por `origin` del seed
  (fallback a la var). Se preserva el flag de origen como `is_active_source`.
- **R5**: `value_segment` vía `classify_value(avg_ticket, low, high)`.
- **R7**: `is_recurring` directo de las métricas.
- Clientes sin órdenes → métricas en 0/null, `value_segment = SIN_COMPRAS`
  (left join preserva todos). **1 fila por `customer_id`.**

### `mart_returns` — devoluciones con contexto

- Input: `ref(int_returns_matched)`.
- Proyección + dimensiones temporales de `request_date` (`return_year/month`).
- Expone `return_category` (R3), `return_status`, `refund_amount`, `days_to_return`,
  `is_early_return`, monto/canal de la orden. **1 fila por `return_id`.**

### `mart_sales_summary` — agregado de ventas

- Inputs: `ref(int_orders_enriched)` (válidas) + `ref(int_returns_matched)`.
- Agrupa por `year, month, sales_channel, category`.
- Métricas: `total_orders`, `unique_customers`, `total_net_revenue`, `avg_ticket`,
  `total_discounts`, `total_returns`, `return_rate_pct` (`returns/orders*100`,
  protegido con `nullif`).
- **1 fila por año/mes/canal/categoría.**

---

## Tests dbt

- **Schema tests** (`_int_models.yml`, `_mart_models.yml`): `unique`/`not_null` de
  PKs, `accepted_values` de `sales_channel` (`MERCADOLIBRE/AMAZON/TIENDA_PROPIA/OTRO`),
  `return_category` y `value_segment` (`ALTO/MEDIO/BAJO/SIN_COMPRAS`),
  `net_amount >= 0` (`dbt_utils`), `not_null` de `is_active`/`is_recurring`.
- **Singulares**:
  - `assert_no_orphan_returns.sql`: falla si hay devoluciones sin orden
    (`customer_id is null` en `int_returns_matched`).
  - `assert_valid_orders_have_payment.sql`: toda orden válida tiene pago confirmado.

---

## DAG (grafo de dependencias)

```
stg_ordenes ─► int_orders_canonical ─► int_orders_valid ─► int_orders_enriched ─┐
stg_devoluciones ──────────────────────────┘                  ▲                 │
stg_productos ────────────────────────────────────────────────┘                │
                                                            ┌──────────────────┼───────────────┐
                                                            ▼                  ▼               ▼
                                                   int_returns_matched  int_customers_orders  mart_orders
                                                            │                  │
stg_clientes ───────────────────────────────────┐          ▼                  ▼
seed_value_thresholds ───────────────────────────┼──────────────────►  mart_customers
seed_active_window ──────────────────────────────┘          │
                                                            ▼
                                                      mart_returns
int_orders_enriched (válidas) + int_returns_matched ─► mart_sales_summary
```

---

## Qué regla vive en qué modelo

| Regla | Modelo(s) | Configuración |
|---|---|---|
| R1: Validez de orden | `int_orders_valid` | `var('plazo_devolucion_dias')` |
| R2: Canal normalizado | `int_orders_enriched` | `seed_channel_mapping.csv` |
| R3: Razón devolución | (STAGING / PySpark) | `RETURN_REASON_PATTERNS` |
| R4: Cliente activo | `mart_customers` | `seed_active_window.csv` + `var('ventana_cliente_activo_meses')` |
| R5: Segmentación valor | `mart_customers` | `seed_value_thresholds.csv` + macro `classify_value()` |
| R6: Orden canónica | `int_orders_canonical` | macros `is_payment_confirmed()` / `canonical_order_ranking()` + `var('estatus_pago_confirmado')` |
| R7: Cliente recurrente | `int_customers_orders` | `var('umbral_recompra_dias')` + `var('min_ordenes_recurrencia')` |

---

## Cambio de parámetro en runtime

```bash
dbt run --vars '{"plazo_devolucion_dias": 15}'
dbt run --vars '{"ventana_cliente_activo_meses": 6}'
dbt run --vars '{"plazo_devolucion_dias": 15, "umbral_recompra_dias": 14}'
```

Para cambios permanentes, editar `dbt_project.yml` → `vars:`.

Capa anterior: [Pseudocodigo_Staging_PySpark.md](Pseudocodigo_Staging_PySpark.md).
