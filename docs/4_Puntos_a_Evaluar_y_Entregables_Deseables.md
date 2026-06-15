# Puntos a Evaluar y Entregables Deseables

## [cite_start]6. Criterios de Evaluación [cite: 76]
[cite_start]Tu entrega será evaluada con base en los siguientes criterios, donde el peso de cada uno refleja la importancia relativa que tiene para el rol: [cite: 77, 78]

| Criterio | ¿Qué evaluamos? | Peso |
| :--- | :--- | :--- |
| **Calidad del código** | Legibilidad, organización, nomenclatura consistente, ausencia de hardcoding. | [cite_start]20% [cite: 79] |
| **Diseño del pipeline** | Separación de capas, modularidad, reutilización de modelos, linaje de datos. | [cite_start]25% [cite: 79] |
| **Tratamiento de datos** | Identificación y resolución de problemas de calidad, documentación de decisiones. | [cite_start]20% [cite: 79] |
| **Abstracción de reglas** | Parámetros configurables, catálogos externos, lógica centralizada y sin duplicación. | [cite_start]20% [cite: 79] |
| **Documentación** | README reproducible, comentarios en código, descripción de modelos dbt, decisiones justificadas. | [cite_start]15% [cite: 79] |

> [cite_start]**Criterios eliminatorios:** La ausencia de cualquiera de los siguientes elementos descalifica la entrega, independientemente de la calidad del resto del trabajo: [cite: 80]
> [cite_start]* **Uso de SQL (DDL y DQL):** debe haber sentencias `CREATE TABLE`, `CREATE VIEW` o equivalentes, así como consultas `SELECT` que demuestren dominio del lenguaje. [cite: 80]
> [cite_start]* **Uso de Python:** debe haber al menos un script `.py` o notebook `.ipynb` funcional con código Python ejecutable. [cite: 80]

---

## 7. Puntos a Evaluar [cite: 81]
A diferencia de los criterios anteriores (que son cualitativos), esta sección lista los entregables concretos que buscamos en tu trabajo. [cite: 82] Piénsalos como una checklist, aunque no es necesario que los abordes en este orden: [cite: 83]

* [cite_start]Análisis Exploratorio de Datos (EDA) [cite: 84]
* [cite_start]Limpieza y transformación de datos [cite: 85]
* [cite_start]Modelado en dbt [cite: 86]
* [cite_start]SQL y Data Warehouse [cite: 87]
* [cite_start]Procesamiento con PySpark [cite: 88]
* [cite_start]Documentación y reproducibilidad [cite: 89]

### [cite_start]Bonus (no obligatorios): [cite: 90]
* [cite_start]Archivos `.yaml` para definición declarativa de procesos o configuraciones. [cite: 91]
* [cite_start]Historial de Git con commits que reflejen el proceso de trabajo incremental. [cite: 92]
* [cite_start]Tests adicionales de dbt más allá de los genéricos (tests singulares, macros de validación). [cite: 93]
* [cite_start]Manejo explícito de al menos uno de los escenarios de cambio descritos en las reglas de negocio (ej: demostrar cómo agregar un nuevo canal o cambiar un umbral). [cite: 94]

---

## [cite_start]8. Entregables y Sesión en Vivo [cite: 95]

### [cite_start]8.1 Qué Debes Entregar [cite: 96]
[cite_start]Al finalizar el tiempo disponible, deberás enviar un repositorio (GitHub, GitLab o archivo comprimido) con la siguiente estructura: [cite: 97]

| Entregable | Descripción | Obligatorio |
| :--- | :--- | :--- |
| **Notebooks (.ipynb)** | EDA y análisis exploratorio por fuente. | [cite_start]Sí [cite: 98] |
| **Scripts Python (.py)** | Procesos de limpieza ejecutables de forma autónoma. | [cite_start]Sí [cite: 98] |
| **Archivos SQL (.sql)** | DDL y DQL del Data Warehouse. | [cite_start]Sí [cite: 98] |
| **Proyecto dbt** | Carpeta dbt con modelos, tests y documentación. | [cite_start]Sí [cite: 98] |
| **Base de datos** | El DWH generado (archivo .duckdb, dump SQL, etc.). | [cite_start]Sí [cite: 98] |
| **README.md** | Instrucciones para reproducir el pipeline desde cero. | [cite_start]Sí [cite: 98] |
| **Archivos .yaml** | Configuración declarativa de procesos. | [cite_start]Bonus [cite: 98] |