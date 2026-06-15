# Contexto General y Objetivos

## [cite_start]1. Contexto General [cite: 8]
Bienvenido/a a esta prueba técnica. [cite_start]Antes de entrar en el caso de uso, queremos darte un poco de contexto sobre el rol para el que estás siendo evaluado/a y lo que esperamos de esta evaluación. [cite: 9] [cite_start]El perfil de Analytics Engineer en nuestro equipo actúa como el puente entre los datos crudos que producen los sistemas operacionales y los equipos de Business Intelligence que consumen esos datos para construir reportes y dashboards. [cite: 10]

[cite_start]En la práctica, esto significa que serás responsable de: [cite: 11]
* [cite_start]**Garantizar** que los datos que llegan al Data Warehouse sean confiables, limpios y bien documentados. [cite: 12]
* [cite_start]**Abstraer** las reglas de negocio de manera que los equipos de BI solo necesiten conectarse a tablas finales, sin preocuparse por la complejidad del procesamiento. [cite: 13]
* [cite_start]**Diseñar** pipelines que puedan evolucionar con el negocio: si una regla cambia, si llega una nueva fuente de datos o si el esquema de una tabla se modifica, el impacto en el pipeline debe ser mínimo y controlado. [cite: 14]
* [cite_start]**Colaborar** con equipos de BI, Data Science y producto para entender sus necesidades y traducirlas en modelos de datos mantenibles. [cite: 15]

> **Nota sobre herramientas:** En el día a día trabajarás principalmente con Google BigQuery como Data Warehouse en la nube. [cite_start]Sin embargo, para esta prueba puedes utilizar cualquier herramienta open source o gratuita que te resulte más cómoda: DuckDB, SQLite, una instancia local de PostgreSQL, Snowflake trial, etc. Lo importante es la calidad del diseño y el razonamiento detrás de tus decisiones, no la herramienta específica. [cite: 16]

Esta prueba está diseñada para ser realista, no perfecta. [cite_start]En el mundo real los datos nunca son limpios, los requisitos cambian y las fuentes son inconsistentes. [cite: 17] [cite_start]No buscamos una solución que haga todo de manera impecable, sino una que demuestre criterio técnico, pensamiento sistémico y buenas prácticas de ingeniería de datos. [cite: 18]

---

## [cite_start]2. Contexto del Caso de Uso [cite: 19]

### [cite_start]La Empresa: Mercado [cite: 20]
[cite_start]Mercado es un e-commerce mexicano fundado en 2019 que vende productos de tres categorías principales: hogar, electrónica y moda. [cite: 21] [cite_start]Opera tanto a través de su tienda en línea propia como de marketplaces externos (MercadoLibre y Amazon México). [cite: 22] [cite_start]En sus primeros tres años, Mercado creció de forma acelerada y, como muchas startups, priorizó la velocidad sobre el orden. [cite: 23] [cite_start]Los datos transaccionales se generaron desde múltiples sistemas que nunca fueron diseñados para hablar entre sí. [cite: 24]

[cite_start]Hoy, el equipo de BI construye sus reportes directamente sobre exports crudos de esos sistemas, lo que genera varios problemas: [cite: 25]
* [cite_start]Los dashboards muestran cifras inconsistentes dependiendo de quién los construyó y sobre qué archivo trabajó. [cite: 26]
* [cite_start]No existe una definición única y centralizada de métricas clave como "ventas netas", "cliente activo" o "tasa de devolución". [cite: 27]
* [cite_start]Cada vez que cambia una regla de negocio, alguien tiene que buscar manualmente en qué archivos y consultas está hardcodeada. [cite: 28]
* [cite_start]No hay trazabilidad: si un número en un dashboard cambia, nadie sabe exactamente por qué. [cite: 29]

### [cite_start]Tu Misión [cite: 30]
Eres el primer Analytics Engineer que contrata Mercado. [cite_start]Tu objetivo es construir desde cero la capa analítica que soporte los reportes del equipo de BI. [cite: 31]

[cite_start]Esta capa debe: [cite: 32]
* [cite_start]Ingerir y limpiar todas las fuentes de datos disponibles, sin importar su estado actual. [cite: 33]
* [cite_start]Estandarizar y enriquecer los datos aplicando las reglas de negocio definidas por el negocio. [cite: 34]
* [cite_start]Exponer tablas finales limpias y confiables que el equipo de BI pueda consumir directamente, sin necesidad de transformaciones adicionales. [cite: 35]
* [cite_start]Estar diseñada para absorber cambios: nuevas fuentes, reglas que evolucionan, esquemas que se modifican. [cite: 36]

> **Consejo:** Piensa en esta prueba como si fuera tu primer sprint real en Mercado. [cite_start]No te entregamos un problema de libro de texto; te entregamos el caos real que encontrarías en el trabajo. [cite: 37]

---

## [cite_start]3. Archivos de Datos [cite: 38]
[cite_start]Recibirás 7 archivos que simulan las fuentes de datos reales de Mercado. [cite: 39] [cite_start]Cada uno proviene de un sistema distinto y tiene su propio conjunto de problemas de calidad. [cite: 40] [cite_start]Parte del reto es identificarlos y documentarlos antes de resolverlos. [cite: 41]

| Archivo | Formato | Entidad | Problema principal | Notas |
| :--- | :--- | :--- | :--- | :--- |
| `clientes_cdmx.csv` | .csv | Clientes | Parte 1/3 del catálogo. Nombres de columnas en español con acentos. | [cite_start]~18,000 registros [cite: 42] |
| `clientes_gdl_mty.csv` | .csv | Clientes | Parte 2/3. Columnas renombradas en inglés, tipos de datos inconsistentes. | [cite_start]~14,000 registros [cite: 42] |
| `clientes_resto.parquet` | .parquet | Clientes | Parte 3/3. Formato diferente. Columna de teléfono mezclada con extensiones. | [cite_start]~21,000 registros [cite: 42] |
| `catalogo_productos.csv` | .csv | Productos | Categoría y subcategoría en una sola columna. Precios con símbolo '$' y comas. | [cite_start]~4,500 SKUs [cite: 42] |
| `ordenes_2022_2023.parquet` | .parquet | Órdenes | ~500K filas. Fechas en múltiples formatos. Canal y estatus combinados en una columna. | [cite_start]Dataset principal [cite: 42] |
| `ordenes_2024.parquet` | .parquet | Órdenes | Continuación con esquema modificado: columnas renombradas, nueva columna de descuento. | [cite_start]~280K filas [cite: 42] |
| `devoluciones.txt` | .txt | Devoluciones | Delimitado por pipe '\|'. Razón de devolución en texto libre. Requiere RegEx para clasificar. | [cite_start]~42,000 registros [cite: 42] |

> **Nota sobre los datasets:** Los datasets fueron generados sintéticamente para esta prueba, pero los problemas de calidad que contienen son representativos de situaciones reales. No asumas que un archivo está "bien" porque su formato es conocido. [cite_start]Parte de la evaluación es tu capacidad de descubrir y documentar los problemas antes de resolverlos. [cite: 43]