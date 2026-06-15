# Capa MARTS

Capa final, orientada a consumo (BI / análisis). Toma las views de INTERMEDIATE
(más `stg_clientes` y dos seeds de configuración), aplica las reglas que faltan
de cerrar (cliente activo por región, segmentación de valor) y materializa
**tablas físicas** listas para conectar dashboards directamente.

Motor: **dbt** sobre DuckDB. Materialización: **table** (se persiste). Schema
destino: `marts`.

---

## 1. Arquitectura y principios

```
int_*  +  stg_clientes  +  seeds  →  mart_*  (tables)  →  BI / dashboards
```

- **Materialización `table`** (`dbt_project.yml`): a diferencia de las views, los
  marts se persisten como tablas → lectura rápida para BI, no recalculan en cada
  query.
- **Una fila por entidad de negocio** en los marts dimensionales (orden, cliente,
  devolución) + un mart de **agregados** (resumen de ventas).
- **Cierre de reglas con seeds**: la ventana de actividad por región (Regla 4) y
  los umbrales de valor por categoría (Regla 5) se resuelven aquí cruzando con
  seeds, vía el macro `classify_value`.
- **Dimensiones temporales derivadas** (year/month/quarter/dow) para slicing en BI.

---

## 2. Inputs (refs / sources / seeds)

| Mart | Inputs |
|---|---|
| `mart_orders` | `ref(int_orders_enriched)` |
| `mart_customers` | `source(staging, stg_clientes)`, `ref(int_customers_orders)`, `ref(seed_value_thresholds)`, `ref(seed_active_window)` |
| `mart_returns` | `ref(int_returns_matched)` |
| `mart_sales_summary` | `ref(int_orders_enriched)`, `ref(int_returns_matched)` |

Seeds de configuración (schema `config`, cargados con `dbt seed`):

| Seed | Regla | Clave | Contenido |
|---|---|---|---|
| `seed_channel_mapping.csv` | R2 | `channel_raw_pattern` | patrón → canal normalizado (se usa en intermediate) |
| `seed_value_thresholds.csv` | R5 | `category` | umbrales bajo/medio/alto por categoría |
| `seed_active_window.csv` | R4 | `origin` | ventana de actividad (meses) por región |

---

## 3. Flujo del proceso

```
int_orders_enriched ─┬─────────────────────────► mart_orders
                     │
                     └─► (válidas) ┐
int_returns_matched ──────────────┼─► mart_sales_summary  (agregado año/mes/canal/categoría)
                     └────────────────────────► mart_returns

int_customers_orders ─┐
stg_clientes ─────────┼─► mart_customers
seed_value_thresholds ┤
seed_active_window ────┘
```

### 3.1 `mart_orders` — órdenes BI-ready

Proyección directa de `int_orders_enriched`: renombra `amount → gross_amount`,
expone `net_amount`, `sales_channel`, `payment_status`, `is_valid_order`, datos
de producto. Agrega dimensiones temporales de `order_date`
(`order_year/month/quarter/day_of_week`). **1 fila por orden canónica.**

### 3.2 `mart_customers` — clientes con segmentación completa (R4, R5, R7)

Punto donde `stg_clientes` se integra con sus métricas. Left joins:
`stg_clientes` ← `int_customers_orders` (por `customer_id`) ← `seed_value_thresholds`
(por `dominant_category`) ← `seed_active_window` (por `origin`).

- **Regla 4 (activo):** recalcula `is_active` con la ventana real por región —
  `last_order_date >= current_date - active_window_months` del seed (fallback a la
  var `ventana_cliente_activo_meses`).
- **Regla 5 (valor):** macro `classify_value(avg_ticket, low, high)` →
  `value_segment` ∈ {`ALTO`, `MEDIO`, `BAJO`, `SIN_COMPRAS`}, con umbrales por
  categoría desde el seed.
- **Regla 7 (recurrente):** `is_recurring` pasa directo de `int_customers_orders`.

Clientes sin órdenes quedan con métricas en 0/null y `value_segment = SIN_COMPRAS`
(el left join preserva todos los clientes). **1 fila por `customer_id`.**

### 3.3 `mart_returns` — devoluciones con contexto

Proyección de `int_returns_matched` + dimensiones temporales de `request_date`
(`return_year/month`). Expone categoría (Regla 3), `days_to_return`,
`is_early_return`, monto y canal de la orden asociada. **1 fila por `return_id`.**

### 3.4 `mart_sales_summary` — agregado de ventas

Agregación por `year, month, sales_channel, category` sobre órdenes **válidas**,
con left join a devoluciones. Métricas: `total_orders`, `unique_customers`,
`total_net_revenue`, `avg_ticket`, `total_discounts`, `total_returns` y
`return_rate_pct` (`returns / orders * 100`, protegido con `nullif`). Grano:
una fila por combinación año/mes/canal/categoría.

---

## 4. Outputs

Materializadas como **table** en el schema `marts` de `mercado.duckdb`. Son el
producto final del pipeline: BI conecta directo a este schema.

| Tabla | Grano | Reglas cerradas |
|---|---|---|
| `marts.mart_orders` | 1 por `order_id` | R1, R2, R6 (heredadas) |
| `marts.mart_customers` | 1 por `customer_id` | R4, R5, R7 |
| `marts.mart_returns` | 1 por `return_id` | R3 |
| `marts.mart_sales_summary` | 1 por año/mes/canal/categoría | agregado |

### Tests (`_mart_models.yml`)

`unique`/`not_null` de PKs, `accepted_values` de `sales_channel`,
`return_category` y `value_segment` (`ALTO/MEDIO/BAJO/SIN_COMPRAS`),
`not_null` de `is_active` e `is_recurring`, `net_amount >= 0` (`dbt_utils`).

---

## 5. Consumo directo por BI (sin transformaciones adicionales)

El objetivo de esta capa es que el equipo de BI conecte y consulte **sin** escribir
limpieza, joins, lógica de negocio ni agregaciones en la herramienta. Cada decisión
de diseño del mart elimina un trabajo que normalmente recaería en BI:

| Trabajo que BI **no** hace | Por qué ya está resuelto en el mart |
|---|---|
| Recalcular / esperar transformaciones | Materialización **`table`**: el resultado está persistido en `marts`; BI hace `SELECT`, no recalcula vistas en cada query. |
| Deduplicar o resolver grano | Grano de negocio fijo: **1 fila por** orden / cliente / devolución. El desempate de reintentos (R6) ya ocurrió aguas arriba. |
| Aplicar reglas de negocio | R1–R7 vienen **precomputadas** como columnas: `is_valid_order`, `value_segment`, `is_active`, `is_recurring`, `return_category`. BI filtra/agrupa por ellas, no las implementa. |
| Hacer joins | El enriquecimiento ya está aplanado: orden × producto, devolución × orden, cliente × métricas. Las tablas son **anchas y autocontenidas**. |
| Escribir funciones de fecha | Dimensiones temporales **derivadas** (`*_year/month/quarter/day_of_week`) listas para slicing directo, sin `date_part` en la herramienta. |
| Agregaciones pesadas | `mart_sales_summary` entrega KPIs **pre-agregados** (revenue, ticket, return_rate) por año/mes/canal/categoría → dashboards sin `GROUP BY` costoso. |
| Adivinar significado/tipo | Nombres canónicos en inglés y tipos correctos (decimales, dates, booleanos) → mapeo directo a campos de BI. |
| Desconfiar de los datos | `dbt test` valida PKs (`unique`/`not_null`), dominios (`accepted_values`) y `net_amount >= 0` antes de publicar. BI confía en claves y catálogos. |

### Modelo de consumo

Las 4 tablas forman un esquema en estrella implícito: tres marts dimensionales
(`mart_orders`, `mart_customers`, `mart_returns`, unibles por `customer_id` /
`order_id` si la herramienta lo requiere) y un mart de agregados
(`mart_sales_summary`) para tableros directos.

Cualquier herramienta con conector a DuckDB (BI, ODBC/JDBC, notebooks) apunta al
schema `marts` y consulta sin capa intermedia. Una consulta de BI es solo lectura:

```sql
-- Ingresos netos y tasa de devolución por mes y canal: cero transformaciones.
SELECT year, month, sales_channel, total_net_revenue, return_rate_pct
FROM   marts.mart_sales_summary
ORDER  BY year, month;

-- Segmentación de clientes activos: filtro directo sobre columnas precomputadas.
SELECT value_segment, count(*) AS clientes
FROM   marts.mart_customers
WHERE  is_active
GROUP  BY value_segment;
```

> En resumen: lo que llega a `marts` ya está **limpio, conformado, enriquecido,
> validado y agregado**. El trabajo de BI se reduce a `SELECT`, filtro y
> visualización.

---

## 6. Conexión y ejecución

dbt abre `mercado.duckdb` vía `profiles.yml` (`type: duckdb`,
`path: /workspace/data/warehouse/mercado.duckdb`).

```bash
dbt run  --select marts     # construye las 4 tablas
dbt test --select marts
# o el pipeline completo:
dbt build                   # seed + run + test en orden de dependencias
```

Tablas finales BI:
- `marts.mart_orders` — análisis de ventas a nivel orden.
- `marts.mart_customers` — segmentación y retención de clientes.
- `marts.mart_returns` — análisis de devoluciones.
- `marts.mart_sales_summary` — KPIs agregados (dashboards directos).

Capa anterior: [Capa_Intermediate.md](Capa_Intermediate.md).
