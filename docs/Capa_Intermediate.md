# Capa INTERMEDIATE

Segunda capa. Toma las tablas `staging.stg_*` (contrato escrito por PySpark) y
aplica las **reglas de negocio** que requieren lógica transversal: resolución de
órdenes canónicas, validez, normalización de canal, enriquecimiento y métricas
por cliente. Es la capa de **lógica compartida**: sus modelos alimentan a varios
marts, evitando repetir la misma transformación.

Motor: **dbt** sobre DuckDB. Materialización: **view** (no se persiste como
tabla; se recalcula al ser consultada). Schema destino: `intermediate`.

---

## 1. Arquitectura y principios

```
staging.stg_*  →  int_*  (views)  →  marts (tables)
   contrato       reglas de negocio
```

- **Materialización `view`** (`dbt_project.yml`): las intermedias no ocupan
  almacenamiento ni se desactualizan; son SQL nombrado y reutilizable.
- **Reglas parametrizadas**: ningún umbral está hardcodeado. Los valores viven en
  `vars` (`dbt_project.yml`) y en `seeds/`. Cambiar una regla = cambiar una var o
  un CSV, no el SQL.
- **Lógica encapsulada en macros** (`macros/`): el criterio de "pago confirmado"
  y el desempate canónico viven en un solo lugar.
- **Regla = un modelo**: cada `int_*` implementa una o pocas reglas, nombradas en
  los comentarios de cabecera.

### Inputs de configuración

| Mecanismo | Archivo | Usado por |
|---|---|---|
| `vars` | `dbt_project.yml` | plazos, ventanas, umbrales, estatus confirmados |
| seed | `seeds/seed_channel_mapping.csv` | normalización de canal (Regla 2) |
| macro | `macros/canonical_order.sql` | `is_payment_confirmed`, `canonical_order_ranking` (R1/R6) |

> Nota: `seed_value_thresholds.csv` y `seed_active_window.csv` también existen
> pero se consumen en MARTS, no aquí.

---

## 2. Inputs (sources / refs)

| Modelo | Inputs | Vars |
|---|---|---|
| `int_orders_canonical` | `source(staging, stg_ordenes)` | `estatus_pago_confirmado` (vía macro) |
| `int_orders_valid` | `ref(int_orders_canonical)`, `source(staging, stg_devoluciones)` | `plazo_devolucion_dias` |
| `int_orders_enriched` | `ref(int_orders_valid)`, `ref(seed_channel_mapping)`, `source(staging, stg_productos)` | — |
| `int_returns_matched` | `source(staging, stg_devoluciones)`, `ref(int_orders_enriched)` | `plazo_devolucion_dias` |
| `int_customers_orders` | `ref(int_orders_enriched)` | `ventana_cliente_activo_meses`, `umbral_recompra_dias`, `min_ordenes_recurrencia` |

Fuentes staging tocadas: `stg_ordenes`, `stg_devoluciones`, `stg_productos`.
**`stg_clientes` NO entra aquí** — va directo a `mart_customers`, porque su único
consumidor es ese mart (no hay reuso que justifique una capa intermedia).

---

## 3. Flujo del proceso

```
stg_ordenes ─► int_orders_canonical ─► int_orders_valid ─► int_orders_enriched ─┬─► int_returns_matched
                  (R6 dedup)              (R1 validez)        (R2 canal +        │      (devolución + contexto)
stg_devoluciones ───────────────────────────┘               join producto)     │
stg_productos ──────────────────────────────────────────────────┘              └─► int_customers_orders
                                                                                       (R4/R5/R7 métricas)
```

### 3.1 `int_orders_canonical` — Regla 6 (registro canónico)

`stg_ordenes` puede tener varias filas por `order_id` (reintentos no
deduplicados en staging). El macro `canonical_order_ranking()` asigna prioridad
con `row_number() over (partition by order_id ...)`:

1. pago confirmado primero (vía `estatus_pago_confirmado`),
2. `updated_at` más reciente (fallback `order_date`),
3. `amount` más alto.

Se conserva `row_priority = 1`. **Salida: 1 fila por `order_id`** + flag
`is_confirmed`.

### 3.2 `int_orders_valid` — Regla 1 (validez)

Sobre las canónicas, cruza con `stg_devoluciones` buscando devoluciones dentro
de `plazo_devolucion_dias` (CTE `early_returns`, join por `order_id` y
`request_date <= order_date + interval`). Calcula:

```
is_valid_order = is_confirmed AND NOT existe_devolución_temprana
```

**No filtra filas** — agrega el flag. Mantener inválidas permite que las
devoluciones se emparejen con cualquier orden aguas abajo.

### 3.3 `int_orders_enriched` — Regla 2 (canal) + enriquecimiento

- Normaliza canal: left join con `seed_channel_mapping` por
  `lower(trim(channel_raw)) = channel_raw_pattern`; sin match → `OTRO`.
- Enriquece con producto: left join `sku_product = sku` → `product_name`,
  `category`, `subcategory`, `catalog_price`.
- Calcula `net_amount = amount - coalesce(discount, 0)`.

Conserva **todas** las órdenes canónicas (válidas e inválidas) con su flag. Es la
**tabla ancha** que consumen los demás modelos y marts.

### 3.4 `int_returns_matched` — devoluciones con contexto

`stg_devoluciones` left join `int_orders_enriched`. Agrega contexto de la orden
(fecha, monto, canal, categoría de producto), recalcula `days_to_return` desde
fechas (`datediff(order_date, request_date)`) y marca `is_early_return`. Una
devolución sin orden → `customer_id` null = **huérfana**, detectada por el test
`assert_no_orphan_returns.sql`.

### 3.5 `int_customers_orders` — Reglas 4, 5, 7 (métricas por cliente)

Solo sobre órdenes **válidas** (`is_valid_order = true`). Agrega por
`customer_id`:

- `total_valid_orders`, `total_spent`, `avg_ticket` (insumo Regla 5),
  `first_order_date`, `last_order_date`.
- `dominant_category`: categoría con más órdenes (`row_number`), insumo de la
  segmentación de valor por categoría (Regla 5).
- `is_active_default`: última orden dentro de `ventana_cliente_activo_meses`
  (Regla 4 default; la ventana real por origin se aplica en el mart).
- `is_recurring` (Regla 7): `total_valid_orders >= min_ordenes_recurrencia` **y**
  número de gaps entre órdenes `>= umbral_recompra_dias` suficiente
  (`qualifying_gaps >= min_ordenes_recurrencia - 1`). Los gaps se calculan con
  `lag(order_date)` por cliente.

**Salida: 1 fila por `customer_id`.**

---

## 4. Outputs

Materializadas como **view** en el schema `intermediate` de
`mercado.duckdb`. No ocupan almacenamiento físico; se recalculan al consultarse.

| View | Grano | Reglas |
|---|---|---|
| `intermediate.int_orders_canonical` | 1 por `order_id` | R6 |
| `intermediate.int_orders_valid` | 1 por `order_id` | R1 |
| `intermediate.int_orders_enriched` | 1 por `order_id` | R2 |
| `intermediate.int_returns_matched` | 1 por `return_id` | R3 (contexto) |
| `intermediate.int_customers_orders` | 1 por `customer_id` | R4, R5, R7 |

### Tests (`_int_models.yml` + singulares)

- Schema tests: `unique`/`not_null` de PKs, `accepted_values` de `sales_channel`
  y `return_category`, `net_amount >= 0` (`dbt_utils`).
- Singulares: `assert_no_orphan_returns.sql` (devoluciones sin orden),
  `assert_valid_orders_have_payment.sql` (toda orden válida tiene pago confirmado).

---

## 5. Ejecución

```bash
dbt deps      # instala dbt_utils (packages.yml)
dbt seed      # carga los 3 CSV de seeds al schema config
dbt run --select intermediate
dbt test  --select intermediate
```

Capa anterior: [Capa_Staging.md](Capa_Staging.md) ·
Capa siguiente: [Capa_Marts.md](Capa_Marts.md).
