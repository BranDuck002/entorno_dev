# Reglas de Negocio

## [cite_start]5. Reglas de Negocio [cite: 106]
[cite_start]Las siguientes reglas de negocio deben ser abstraídas, implementadas y documentadas en tu pipeline. [cite: 107] [cite_start]Son el corazón del caso de uso y el área donde evaluamos con mayor detalle la calidad de tu pensamiento como Analytics Engineer. [cite: 108]

> **Principio de Diseño:** Ningún valor numérico que defina una regla debe estar hardcodeado en el código. Todo umbral, plazo o clasificación debe ser configurable desde un único punto (variables dbt, archivo de configuración, constante Python). [cite_start]Si mañana el negocio cambia un número, solo debe tocarse en un lugar. [cite: 109]

---

### [cite_start]Regla 1: Validez de una Orden [cite: 110]
[cite_start]Una orden se considera válida únicamente cuando cumple todas las condiciones siguientes: [cite: 111]
* [cite_start]El pago fue confirmado (el estatus de pago es 'confirmado' o equivalente en los datos crudos). [cite: 112]
* [cite_start]No tiene una devolución asociada registrada dentro de los primeros 30 días desde la fecha de compra. [cite: 113]
* [cite_start]No es un duplicado: si existe más de un registro para el mismo `order_id`, solo se conserva el registro más reciente con estatus válido. [cite: 114]

* **Escenario de cambio esperado:** El plazo de 30 días para invalidar una orden por devolución puede cambiar a 15 días en el siguiente trimestre. [cite_start]Tu implementación debe permitir este cambio sin modificar la lógica del modelo, solo el valor del parámetro. [cite: 115]

---

### [cite_start]Regla 2: Normalización de Canal de Venta [cite: 116]
[cite_start]Los datos crudos contienen el canal de venta con múltiples representaciones para el mismo canal. [cite: 117] [cite_start]Debes normalizarlos a un catálogo único: [cite: 118]

| Valores en datos crudos (ejemplos) | Canal normalizado |
| :--- | :--- |
| `"meli"`, `"ML"`, `"MercadoLibre"`, `"mercado libre"`, `"MELI"` | [cite_start]**MERCADLIBRE** [cite: 119] |
| `"amz"`, `"Amazon"`, `"AMAZON MX"`, `"amazon_mx"` | [cite_start]**AMAZON** [cite: 119] |
| `"tienda"`, `"web"`, `"propia"`, `"store"`, `"ecommerce"` | [cite_start]**TIENDA_PROPIA** [cite: 119] |
| Cualquier otro valor no reconocido | [cite_start]**OTRO** [cite: 119] |

* **Escenario de cambio esperado:** En el futuro podrían incorporarse nuevos canales (ej: TikTok Shop, Shein). [cite_start]Tu diseño debe permitir agregar un nuevo canal al catálogo sin modificar la lógica de transformación, solo el catálogo de mapeo. [cite: 120]

---

### [cite_start]Regla 3: Clasificación de Razón de Devolución [cite: 121]
El archivo de devoluciones contiene el campo `razon_devolucion` en texto libre. [cite_start]Debes clasificarlo en las siguientes categorías usando expresiones regulares: [cite: 122]

| Categoría | Ejemplos de texto libre que la activan |
| :--- | :--- |
| **PRODUCTO_DAÑADO** | [cite_start]`"llegó roto"`, `"producto dañado"`, `"caja golpeada"`, `"defectuoso"` [cite: 123] |
| **TALLA_INCORRECTA** | [cite_start]`"talla equivocada"`, `"no me quedó"`, `"diferente medida"`, `"muy grande"` [cite: 123] |
| **NO_LLEGÓ** | [cite_start]`"no llegó"`, `"no recibí"`, `"perdido en tránsito"`, `"nunca llegó el paquete"` [cite: 123] |
| **ARREPENTIMIENTO** | [cite_start]`"ya no lo quiero"`, `"compré por error"`, `"cambié de opinión"` [cite: 123] |
| **OTRO** | [cite_start]Cualquier texto que no coincida con las categorías anteriores [cite: 123] |

* **Escenario de cambio esperado:** El equipo de negocio podría solicitar agregar nuevas categorías (ej: `PRODUCTO_INCORRECTO`, `FRAUDE`) o afinar los patrones RegEx existentes. [cite_start]Tu diseño debe centralizar todos los patrones en un único lugar configurable, no dispersarlos en el código. [cite: 124]

---

### [cite_start]Regla 4: Definición de Cliente Activo [cite: 125]
[cite_start]Un cliente se considera activo si ha realizado al menos una orden válida (según Regla 1) en los últimos 12 meses, contados desde la fecha de ejecución del pipeline. [cite: 126]

* [cite_start]**Escenario de cambio esperado:** La definición de 'activo' puede variar por segmento o región: clientes de la CDMX podrían necesitar 6 meses de ventana, mientras que los del resto del país podrían tener 18. Tu modelo debe soportar esta segmentación sin duplicar lógica. [cite: 127]

---

### [cite_start]Regla 5: Segmentación de Valor de Cliente [cite: 128]
[cite_start]El ticket promedio de cada cliente se segmenta en ALTO, MEDIO o BAJO. [cite: 129] [cite_start]Los umbrales no son absolutos: dependen de la categoría de producto que más compra ese cliente. [cite: 130] [cite_start]Un cliente de Electrónica tiene umbrales distintos a uno de Moda o Hogar. [cite: 131] [cite_start]Los umbrales iniciales por categoría son los siguientes: [cite: 132]

| Categoría | Umbral BAJO a MEDIO | Umbral MEDIO a ALTO | Ejemplo |
| :--- | :--- | :--- | :--- |
| **Electrónica** | < $1,500 MXN | > $5,000 MXN | [cite_start]Ticket $3,200: **MEDIO** [cite: 133] |
| **Moda** | < $500 MXN | > $2,000 MXN | [cite_start]Ticket $700: **MEDIO** [cite: 133] |
| **Hogar** | < $8.00 MXN | > $3,500 MXN | [cite_start]Ticket $4,000: **ALTO** [cite: 133] |

* **Escenario de cambio esperado:** Si se agrega una nueva categoría de productos (ej: Deportes), la regla de segmentación no debe romperse ni requerir modificación en la lógica central. Los umbrales deben vivir en una tabla de configuración o un archivo de parámetros, no en sentencias IF/CASE del modelo. [cite: 134]

---

### Regla 6: Registro Canónico de una Orden [cite: 135]
Una misma orden puede tener múltiples registros en los datos crudos (reintentos de pago, cambios de dirección, correcciones manuales). [cite: 136] Para cada `order_id` debes conservar un único registro canónico aplicando la siguiente lógica de prioridad: [cite: 137]
1. Primero: el registro con estatus de pago **confirmado**. [cite: 138]
2. Si hay empate: el registro con la **fecha de actualización más reciente**. [cite: 139]
3. Si sigue el empate: el registro con el **monto más alto**. [cite: 140]

* **Escenario de cambio esperado:** El criterio de desempate podría cambiar en el futuro (ej: priorizar el registro del canal propio sobre marketplaces). [cite_start]La lógica de priorización debe estar encapsulada en un lugar que permita este ajuste sin reescribir el modelo completo. [cite: 141]

---

### [cite_start]Regla 7: Cliente Recurrente [cite: 142]
[cite_start]Un cliente se considera recurrente si cumple las dos condiciones siguientes: [cite: 143]
* [cite_start]Tiene al menos 2 órdenes válidas (según Regla 1). [cite: 144]
* Esas órdenes están separadas por un mínimo de 7 días entre sí. [cite: 145]

* **Nota sobre el parámetro:** El umbral de 7 días es un parámetro de negocio que se revisa trimestralmente. [cite_start]Si cambia, solo debe modificarse en un lugar del pipeline. [cite: 146, 147]