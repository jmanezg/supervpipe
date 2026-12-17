# SuperVPipe · De la supervisión a la gestión del ciclo de vida

Este documento conserva la exploración inicial y las hipótesis de evolución. El [MVP de SuperVPipe](../README.md) se concentra en supervisar los pipelines existentes. La ejecución gestionada, el suministro de runtimes y las actualizaciones automáticas son posibilidades posteriores.

## 1. El primer día y el pipeline 201

Imaginemos una empresa con 200 pipelines. Algunos son DAGs de Airflow que lanzan trabajos Spark. Otros son scripts de Python con cron, aplicaciones Flink y procesos de un servicio administrado. Cada equipo eligió herramientas razonables para su problema. Ahora alguien tiene que responder tres preguntas para toda la empresa.

- ¿Qué alimenta el informe de ventas, cuándo se actualizó por última vez y quién puede resolver un atraso?
- ¿Dónde se está ejecutando una versión afectada por un problema y qué dependencias quedarían comprometidas al actualizarla?
- ¿Qué podemos cambiar hoy, con qué evidencia y cómo nos recuperamos si algo sale mal?

**El primer día**, el equipo conecta los sistemas a los que ya tiene acceso y obtiene un inventario útil, con sus huecos visibles. Puede empezar a trabajar sin migrar código, reemplazar su orquestador ni instalar un agente en cada proceso.

**Cuando llega el pipeline 201**, el equipo puede seguir usando sus propias herramientas o adoptar una implementación que ya incorpora instrumentación, pruebas, decisiones de ejecución, documentación y una política de actualizaciones. Ambos caminos conducen al mismo inventario y a las mismas herramientas de gestión. Los otros 200 pueden quedarse donde están.

La oportunidad aparece cuando lo aprendido al operar los primeros 200 mejora lo que ofrecemos para el siguiente, y esas mejoras vuelven a estar disponibles para los existentes.

## 2. Principios de la visión ampliada

1. **Integrar lo que existe es una función permanente.** Un pipeline externo puede permanecer años bajo observación y seguir siendo un ciudadano de primera clase.
2. **Ofrecer una forma recomendada de integrar.** Publicamos un contrato de instrumentación y operación. Lo implementamos también en nuestros propios runtimes y patrones mantenidos, para que el equipo pueda adoptar el contrato sin tener que construir todo lo que lo rodea.
3. **La adopción se decide por pipeline.** Distintos grados de integración conviven en la misma organización. Incluso dentro de un pipeline, la ejecución, las alertas y las actualizaciones pueden tener responsables distintos.
4. **Mantener es parte del producto.** Cada versión que distribuimos exige pruebas, un alcance de soporte, avisos de incompatibilidad y procedimientos de actualización y recuperación.
5. **La lógica de negocio pertenece al equipo.** El framework admite código propio. Los templates son una opción de reutilización. El valor central reside en comprender y operar el conjunto durante su vida útil.

## 3. Tres niveles de integración progresiva

| Nivel | Qué incorpora el equipo | Qué recibe | Qué conserva |
| --- | --- | --- | --- |
| **1 · Pasivo** | Acceso de lectura a APIs, catálogos, registros de ejecución o repositorios disponibles. | Inventario, relaciones observables, salud, propietarios, versiones conocidas y puntos ciegos. | Código, ejecución y autoridad sobre los cambios. |
| **2 · Instrumentado** | Un SDK, plugin, agente o emisor de eventos estándar en los procesos elegidos. | Identidad de ejecución, métricas comparables, entradas y salidas reales, versión efectiva y señales de recuperación cuando el motor las expone. | Su implementación y su entorno. Puede delegar acciones concretas. |
| **3 · Gestionado** | Responsabilidades explícitas sobre empaquetado, despliegue, ejecución o mantenimiento. Puede adoptar una implementación nuestra o conectar su propia cadena de despliegue. | Versiones fijadas, pruebas de compatibilidad, cambios graduales, políticas de actualización y recuperación según las capacidades verificadas. | La lógica de negocio, los datos y el control sobre los permisos delegados. |

Los niveles describen formas de adopción. **Observar más y tener permiso para actuar son decisiones independientes.** Un pipeline bien instrumentado puede seguir siendo de solo lectura. Un sistema externo puede permitir reintentar una tarea por API sin exponer su código ni sus dependencias.

El equipo debe poder revocar una acción, retirar la instrumentación o recuperar la operación. Mientras el entorno lo permita, se conserva la identidad y el historial al cambiar de nivel. Una migración de estado requiere su propio procedimiento.

### Una adopción posible

En el ejemplo de los 200 pipelines, 150 podrían quedar en modo pasivo, 40 instrumentados y 10 gestionados. Son cifras ilustrativas. El éxito se mide por el trabajo operativo que el equipo puede resolver y por la confianza de sus decisiones. No hay una cuota de migración al tercer nivel.

## 4. Qué significa comprender un pipeline

Un DAG, un trabajo de Spark y una tabla pueden ser tres vistas de una misma operación. Contarlos como tres pipelines llevaría a duplicar alertas y a atribuir mal los costos. El modelo común debe poder representar tanto la unidad que reconoce el negocio como las piezas técnicas que la implementan.

| Objeto | Pregunta que responde |
| --- | --- |
| Pipeline lógico | ¿Qué resultado produce, para quién y con qué objetivo de servicio? |
| Despliegue | ¿En qué cuenta, entorno, motor y versión está instalado? |
| Tarea y ejecución | ¿Qué se ejecutó realmente, bajo qué proceso padre y con qué resultado? |
| Datos y dependencias | ¿Qué leyó, qué produjo, qué consumidores tiene y qué software utilizó? |
| Estado de procesamiento | ¿Desde dónde puede continuar? ¿Qué cursor, partición, offset o checkpoint interviene? |
| Capacidades y permisos | ¿Qué se puede observar o hacer aquí, quién lo permite y bajo qué condiciones? |
| Cambio y evidencia | ¿Qué se propuso, qué se probó, quién lo aprobó y qué ocurrió después? |

Cada dato relevante conserva **fuente, fecha y grado de certeza**. El repositorio puede declarar una versión y el proceso estar ejecutando otra. Si se conoce únicamente la primera, el inventario debe decirlo. Una coincidencia de nombres sirve para proponer una relación que se pueda confirmar. Por sí sola es insuficiente para autorizar una actualización.

Partiríamos del [modelo de OpenLineage](https://openlineage.io/docs/spec/object-model/) para trabajos, ejecuciones y datasets, y de su [jerarquía de ejecuciones](https://openlineage.io/docs/spec/job-hierarchy/) para vincular al orquestador con el trabajo que inicia. Añadiríamos la información operativa que necesitemos para versiones, soporte, permisos y planes de cambio. Un adaptador específico conserva los detalles de cada motor.

## 5. Cómo funcionaría el framework

```mermaid
flowchart TB
    A["Pipelines existentes"] -->|"APIs y metadatos"| D["Adaptadores"]
    B["Pipelines instrumentados"] -->|"Eventos y métricas"| D
    C["Implementaciones mantenidas"] -->|"Contrato integrado"| D
    D --> E["Inventario común e historial"]
    E --> F["Dependencias, salud e impacto"]
    G["Versiones, pruebas y políticas"] --> H["Plan de cambio"]
    F --> H
    H --> I{"¿Hay evidencia y permiso?"}
    I -->|"Faltan"| J["Informe y pasos pendientes"]
    I -->|"Sí"| K["Acción mediante el sistema autorizado"]
    K --> L["Verificación del resultado"]
    L --> E
```

El **plano de control** reúne metadatos, correlaciona señales, calcula impacto y registra decisiones. La ejecución puede seguir en el **entorno del cliente**, incluido su orquestador y su CI/CD. Ofrecer un runtime mantenido y alojar los datos del cliente son decisiones distintas.

Un adaptador debería declarar por separado si puede descubrir, leer ejecuciones, identificar la versión efectiva, obtener métricas, reintentar, desplegar o recuperar estado. Para una acción se necesita que el sistema la soporte, que el cliente la autorice y que se cumplan sus precondiciones. Ante una señal contradictoria, el informe debe mostrar qué falta verificar.

### Qué puede hacer el usuario desde un mismo lugar

- **Inventario y descubrimiento.** Buscar por equipo, tecnología, fuente, destino, versión, costo o criticidad. Corregir relaciones y asignar responsables.
- **Observabilidad.** Seguir una ejecución entre herramientas, agrupar alertas y distinguir un proceso exitoso de un resultado atrasado o incompleto.
- **Mantenimiento y gobernanza.** Localizar despliegues afectados, revisar dependencias y vulnerabilidades, evaluar políticas y registrar excepciones con responsable y vencimiento.
- **Optimización.** Recomendar cambios de recursos, particionado o paralelismo con una línea de base comparable. Verificar costo, latencia y calidad después del cambio.
- **Operación.** Delegar acciones puntuales, por ejemplo un reintento, una recarga histórica o una actualización. Explicar qué datos podrían reescribirse antes de ejecutarlas.

## 6. Qué ofrecemos cuando el equipo elige nuestra integración

Conviene dejar tres piezas disponibles por separado para que el cliente pueda adoptar solo las que le sirven.

| Pieza | Qué mantenemos nosotros | Ejemplo de uso |
| --- | --- | --- |
| **Contrato y herramientas de integración** | Identificadores, eventos, semántica de métricas, adaptadores, SDK y pruebas de conformidad. | Un equipo conserva su job Spark y publica las métricas de calidad que necesitamos para verificar un cambio. |
| **Runtime mantenido** | Imagen reproducible, versiones compatibles, inventario de dependencias, instrumentación, parches y política de soporte. | El equipo ejecuta su propio código Python en una imagen mantenida dentro de su cuenta. |
| **Implementación de referencia** | Comportamiento probado para una combinación concreta de fuente, procesamiento y destino. Incluye controles, perfiles de recursos, alertas, recuperación y migraciones. | Un pipeline incremental de API a Delta usa paginación, reintentos y escritura por clave ya probados. El cliente aporta la transformación particular. |

Una implementación mantenida expresa nuestra visión de una integración ideal mediante **software que el cliente puede adoptar y pruebas que puede ejecutar**. El equipo que mantenga su propio runtime también debería poder demostrar que cumple el contrato.

Cada versión publicada declara su alcance. Si un usuario sustituye el escritor, por ejemplo, las métricas generales pueden seguir funcionando, mientras que la garantía de idempotencia queda pendiente de volver a probar. Una recuperación de Flink con estado y un reintento de un lote de Python requieren comprobaciones diferentes.

## 7. Ejemplo de principio a fin

Aparece una actualización de una biblioteca compartida por varios equipos. Con la misma consulta se obtiene un plan para instalaciones externas y gestionadas. El ejemplo ilustra el comportamiento deseado de una futura interfaz.

```text
pipeline upgrade --plan

ventas-diarias       REVISAR     Versión declarada en Git. Imagen en ejecución desconocida.
pedidos-api          PROPONER    Versión confirmada. Pruebas aprobadas. Despliega el equipo.
eventos-facturacion  BLOQUEAR    La nueva versión cambia la ruta de la tabla histórica.
catalogo-productos   PILOTO      Pruebas aprobadas. Despliegue piloto autorizado por política.
```

En el primer caso, el resultado útil es saber qué evidencia pedir y a quién. En el segundo, se entrega un cambio revisable al equipo. En el tercero, se impide una acción peligrosa incluso con permisos suficientes. En el cuarto, se verifica la salida del piloto antes de ampliar el despliegue.

Hay un antecedente concreto para la tercera fila. En [dlt 1.30](https://dlthub.com/docs/release-notes/1.30) cambió la resolución de algunas rutas. El [cambio técnico](https://github.com/dlt-hub/dlt/pull/4283) documenta una configuración poco frecuente en la que una tabla Delta puede quedar en la ubicación anterior y el escritor abrir otra vacía. Volver a una imagen anterior no revierte por sí mismo datos escritos, offsets confirmados ni esquemas modificados.

## 8. Qué existe y dónde competiríamos

Revisión de documentación pública del 17 de diciembre de 2026. Las capacidades de cada proveedor se describen según sus propias fuentes. No se hicieron pruebas de producto. La última columna propone una comprobación para una demostración técnica.

| Referente | Solapamiento documentado | Qué pediría demostrar |
| --- | --- | --- |
| **DataKitchen** | [Observability](https://datakitchen.io/products/dataops-observability/) recibe eventos mediante agentes, API y SDK sobre herramientas existentes. [Automation](https://datakitchen.io/products/dataops-automation/) coordina procesos, pruebas y despliegues. Ofrece [imágenes preconstruidas](https://docs.datakitchen.io/automation/recipe-nodes/container-nodes/container-images/). | Partir de un pipeline observado y determinar qué versiones ejecuta. Aplicar un parche a varias instalaciones con distinta autoridad y verificar datos y estado después del cambio. |
| **Dagster** | [Airlift](https://dagster.io/integrations/airflow) observa Airflow 2 y facilita migrar tareas o DAGs gradualmente. [Pipes](https://dagster.io/docs/integrations/external-pipelines) invoca código externo y permite recibir metadatos. [Dagster+](https://dagster.io/docs/deployment/dagster-plus) ofrece ejecución serverless o híbrida. | Mantener una parte de la operación indefinidamente en otros orquestadores y gestionar sus dependencias junto con las propias. El mecanismo de observación de Airlift citado requiere la API de Airflow 2. |
| **Acceldata** | [ADOC](https://docs.acceldata.io/adoc/documentation/working-with-pipelines) recoge ejecuciones por conectores, SDK u OpenLineage. Su documentación deja el inicio de las corridas en el orquestador. | Pasar de la detección a un cambio de runtime autorizado en el sistema de origen, con verificación de recuperación. |
| **Unravel** | [Integración y automatización por carga](https://docs.unraveldata.com/) con acceso por API para determinadas plataformas y recomendaciones sujetas a aprobación o aplicación automática. | Extender una optimización a una actualización de software que afecte a varios motores y requiera migrar estado. |
| **Astronomer** | [Astro Runtime](https://www.astronomer.io/docs/runtime/upgrade-astro-runtime) y [pruebas de actualización](https://www.astronomer.io/docs/astro/cli/test-your-astro-project-locally/) para detectar cambios de paquetes y errores de importación de DAGs de Airflow. | Comprobar el efecto de ese cambio sobre el proceso externo que lanza el DAG y sobre los datos producidos. |
| **IBM StreamSets** | [Plantillas e instancias parametrizadas](https://www.ibm.com/docs/en/streamsets-controlhub?topic=instances-managing-jobs), [actualizaciones de pipelines](https://docs.streamsets.com/controlhub/latest/help/controlhub/UserGuide/Jobs/Jobs-Managing.html) y [gestión de versiones del motor](https://www.ibm.com/docs/en/streamsets-controlhub?topic=deployments-upgrading-engines). | Incorporar aplicaciones ajenas a su motor conservando su ejecución y aplicarles las mismas políticas de mantenimiento. |

**Lectura competitiva.** DataKitchen es el referente más cercano por amplitud de los evaluados. Dagster es el más instructivo para el recorrido de adopción gradual. Los componentes principales existen y un equipo de plataforma también podría integrarlos por su cuenta. Queda por demostrar que podemos reducir el costo de mantener un conjunto mixto durante años, especialmente cuando parte de ese conjunto seguirá siendo externo.

La pregunta que nos diferencia en una demostración es concreta. Si una empresa nunca migra sus 150 pipelines externos, ¿qué trabajo de mantenimiento le ahorramos cada mes y cuánto más podemos resolver para los otros 50?

## 9. Validación futura del mantenimiento gestionado

Empezar con un equipo que conserve dos formas de ejecución y pueda mostrar un cambio reciente que afectó a varias instalaciones. Pedir el registro del incidente o la actualización, quién intervino, qué tuvo que comprobar y cuánto tardó. Elegir las integraciones iniciales a partir de ese caso.

1. **Conectar sin migrar.** Importar un flujo orquestado que lanza un trabajo externo y otro independiente. Reconstruir responsables, ejecuciones y destinos. Validar con el operador las relaciones correctas, las omitidas y las duplicadas.
2. **Instrumentar una sola pieza.** Demostrar qué pregunta antes imposible se puede responder ahora, por ejemplo qué versión escribió una partición determinada. Conservar el historial del mismo pipeline.
3. **Ofrecer nuestra integración de referencia.** Añadir una instancia gestionada junto a las anteriores. Usar un patrón simple, como REST incremental a Delta, solo si corresponde al caso real.
4. **Ensayar un cambio transversal.** Ejecutar un plan sobre el conjunto. Incluir una versión desconocida, una incompatibilidad conocida y un piloto autorizado en un entorno aislado. Comprobar las salidas, el estado y las alertas antes y después de un fallo.
5. **Repetir con otra actualización.** Comparar con las herramientas y automatizaciones que el equipo ya utiliza. Contabilizar también el costo de mantener nuestros adaptadores y las pruebas.

Medir tiempo hasta el primer inventario útil, relaciones erróneas, porcentaje de versiones verificadas, minutos de operador, falsos bloqueos, cambios peligrosos omitidos y tiempo de recuperación. Si solo aportamos valor después de migrar toda la ejecución, habrá fallado la premisa central de adopción progresiva.

### Decisiones que siguen abiertas

- ¿Qué pareja de sistemas aparece con más frecuencia en los equipos que sufren el problema y qué cambio costoso comparten?
- ¿Quién responde por un incidente cuando el cliente delega el runtime y conserva el código, las credenciales y la infraestructura?
- ¿Qué señales pueden salir de la cuenta del cliente y qué controles deben poder funcionar de forma local?
- ¿Cuánto cuesta mantener cada combinación de versión, motor y destino frente al ahorro que obtiene el cliente?
