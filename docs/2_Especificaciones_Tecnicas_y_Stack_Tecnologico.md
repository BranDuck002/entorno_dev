# Especificaciones Técnicas y Stack Tecnológico

## [cite_start]4. Especificaciones Técnicas [cite: 51]

### [cite_start]4.1 Arquitectura de Datos Esperada [cite: 52]
[cite_start]Deberás construir un pipeline de datos organizado en cuatro capas. [cite: 53] [cite_start]Esta arquitectura es el estándar que usamos en producción y es fundamental que la respetes en tu entrega: [cite: 54]

| Capa | Responsabilidad | Descripción |
| :--- | :--- | :--- |
| **RAW** | Ingesta sin transformación | Los archivos originales como los recibes. [cite_start]No se modifican. [cite: 55] |
| **STAGING** | Limpieza estructural | Un modelo por fuente. Corrección de tipos, nombres de columnas, nulos, duplicados. [cite_start]Sin reglas de negocio. [cite: 55] |
| **INTERMEDIATE** | Integración y enriquecimiento | Unificación de fragmentos, joins entre entidades, aplicación de reglas de negocio. [cite_start]Modelos reutilizables. [cite: 55] |
| **MARTS** | Tablas BI-ready | Tablas finales optimizadas para consumo. El equipo de BI solo conecta aquí. [cite_start]Sin transformaciones adicionales. [cite: 55] |

> **Importante:** La separación entre capas no es opcional. Un modelo que limpia y aplica reglas de negocio al mismo tiempo es una señal de diseño deficiente. [cite_start]Cada capa debe tener una única responsabilidad. [cite: 56]

---

### [cite_start]4.2 Stack Tecnológico [cite: 57]
El uso de las siguientes herramientas es obligatorio. [cite_start]Parte de la evaluación es que cada herramienta se use donde tiene sentido, no de manera forzada: [cite: 58]

| Herramienta | Obligatorio | Uso esperado |
| :--- | :--- | :--- |
| **Python (pandas, etc.)** | Sí | [cite_start]EDA, limpieza inicial, procesamiento con RegEx, scripts de ingesta automatizada. [cite: 59] |
| **SQL** | Sí | [cite_start]DDL para creación de tablas, DQL para consultas de validación y construcción de marts. [cite: 59] |
| **PySpark** | Sí | Procesamiento del dataset grande de órdenes. [cite_start]Debe justificarse su uso. [cite: 59] |
| **dbt** | Sí | Modelado de las capas STAGING → INTERMEDIATE → MARTS. [cite_start]Tests y documentación. [cite: 59] |
| **Data Warehouse** | Libre elección | DuckDB, SQLite, BigQuery sandbox, Snowflake trial u otro. [cite_start]El diseño debe ser portable. [cite: 59] |
| **Git** | Recomendado | Control de versiones del proyecto. [cite_start]Bonus si el historial de commits refleja el proceso de trabajo. [cite: 59] |

---

### [cite_start]4.3 Principios de DataOps que Debes Demostrar [cite: 60]
[cite_start]Tu pipeline será evaluado también por su capacidad de evolucionar sin requerir reescritura. [cite: 61] [cite_start]Específicamente, debe poder absorber los siguientes escenarios de cambio sin modificaciones estructurales mayores: [cite: 62]
* [cite_start]Cambio en un umbral numérico de una regla de negocio (ej: el plazo de devoluciones cambia de 30 a 15 días). [cite: 63]
* [cite_start]Llegada de un nuevo archivo con un esquema diferente que representa una nueva fuente del mismo dominio. [cite: 64]
* [cite_start]Una columna que hoy viene combinada y mañana se separa en dos columnas independientes. [cite: 65]
* [cite_start]Una tabla dimensional que hoy es estática y mañana necesita historial (Slowly Changing Dimension Type 2). [cite: 66]
* [cite_start]Reprocesamiento parcial: recalcular solo un rango de fechas específico sin afectar el resto de los datos. [cite: 67]

> **Consejo de diseño:** La forma más común de demostrar esto es mediante parámetros configurables (variables en dbt, constantes en Python), modularización clara de transformaciones y separación explícita entre lógica de limpieza y lógica de negocio. [cite_start]No te preguntes '¿cómo resuelvo esto hoy?' sino '¿cómo diseño esto para que un cambio futuro sea un ajuste de una línea?' [cite: 68]