# SuperVPipe · Primer producto

**Decisión de producto del 17 de diciembre de 2026.** El primer producto une bajo una misma supervisión a pipelines heterogéneos que ya existen. El usuario inicial es quien responde por el funcionamiento y los datos de varios equipos o sistemas. La unidad de valor es un problema que puede detectar, entender y asignar a tiempo.

## Qué delega el cliente

El cliente autoriza acceso de lectura, elige una integración o escribe una propia, identifica responsables y aclara expectativas que solo su negocio conoce. Por ejemplo, puede indicar qué día no opera una fuente o cuántos minutos admite de demora.

SuperVPipe debe descubrir los procesos accesibles, armar una ficha por proceso, recoger señales periódicamente, evaluar su salud con criterios comunes y explicar los cambios. Cada conector declara su cobertura. Si falta información, el producto debe indicar cuál y cómo obtenerla. Un equipo que integre un sistema nuevo debe poder aprovechar los controles existentes sin volver a programar un monitor.

## La ficha que queremos ofrecer

- **Identidad.** Propósito, equipo, entorno, criticidad, tecnologías y relaciones con otros procesos. Un DAG y el job que dispara pueden ser partes del mismo flujo.
- **Operación.** Último intento, último éxito, duración habitual y actual, errores recientes, reintentos y ejecuciones esperadas que faltan.
- **Entrega.** Último dato verificable en destino, progreso, retraso y conciliación de entradas, salidas, rechazos y duplicados según la lógica del flujo.
- **Software y seguridad.** Artefacto desplegado, paquetes y versiones, antigüedad según política, avisos aplicables y evidencia de la revisión.
- **Cobertura.** Fuente, instante y período de cada señal, última recolección exitosa, alcance de permisos y controles que aún no se pueden evaluar.
- **Acción sugerida.** Qué revisar primero, con evidencia y enlace al origen. La ejecución de cambios sigue a cargo del equipo.

## Cómo interpretar la salud

Un único color es insuficiente. Un lote puede haber terminado bien, haber llegado tarde y contener una brecha de entrega al mismo tiempo. Cada control tiene un estado y una razón. La prioridad de atención debe conservar visibles las dimensiones sin evidencia.

| Caso | Evidencia necesaria | Qué mostrar |
| --- | --- | --- |
| Corrida ausente | Instante esperado, zona horaria, excepciones, plazo y cobertura del historial | Si venció el plazo y falta el inicio, indicar qué turno está ausente. Distinguir una pausa planificada y una falla al consultar. |
| Streaming detenido | Progreso del origen y del consumidor, actividad esperada y último avance | Distinguir una fuente ociosa de un consumidor que dejó de avanzar. Un proceso en ejecución por sí solo no acredita progreso. |
| Posible pérdida | Claves o secuencias comparables, ventana cerrada, política de entrega y tratamiento de descartes | Mostrar faltantes verificables y el alcance de la comparación. Investigar filtros, retrasos y reintentos antes de afirmar pérdida definitiva. |
| Dependencia antigua | Versión efectiva y política de soporte o versión de referencia | Explicar qué versión se encontró y por qué requiere revisión. |
| Vulnerabilidad | Componente instalado, versión, fuente del aviso y momento de evaluación | Mostrar el aviso asociado y los despliegues alcanzados. Una versión antigua por sí sola no acredita vulnerabilidad. |
| Silencio de la integración | Frecuencia de recolección, latido y último intento | Marcar la información vencida y distinguir una falla de observación de una falla del pipeline. |

## Contrato de extensibilidad

El mismo camino debe servir para una integración mantenida por SuperVPipe y para una propia. Las señales opcionales amplían las comprobaciones disponibles.

```mermaid
flowchart LR
    A["APIs y eventos"] --> D["Adaptadores"]
    B["Código y artefactos"] --> D
    C["Integración del cliente"] --> D
    D --> E["Inventario, evidencia e historial"]
    E --> F["Controles de salud"]
    F --> G["Vista común y alertas"]
```

El primer mecanismo externo es un [documento JSON versionado](integraciones.md) que cualquier lenguaje puede producir. El adaptador Python permite integraciones más profundas. Antes de considerar completa la extensibilidad, una integración de terceros debe poder declarar capacidades, probarse con casos de conformidad y actualizarse sin modificar el núcleo.

## Criterios para declarar listo el MVP

1. Conectar un orquestador real y un sistema propio con permisos de lectura. Encontrar un pipeline nuevo en el siguiente ciclo y conservar su historial y anotaciones al volver a sincronizar.
2. Explicar un flujo de varias herramientas y un proceso independiente. Evitar uniones automáticas ambiguas y señalar las relaciones pendientes de verificar.
3. Detectar un fallo, una ejecución omitida y una ejecución tardía. Comprobar que las excepciones programadas y las ventanas sin cobertura no produzcan falsas omisiones.
4. Mostrar una discrepancia de entrega incluso cuando el orquestador indique éxito. Ensayar por separado un retraso recuperable y una diferencia que persiste al cierre.
5. Asociar un paquete desactualizado y un aviso de seguridad a los despliegues correctos, distinguiendo código declarado de versiones observadas.
6. Desconectar una integración y comprobar que el usuario recibe un aviso de pérdida de visibilidad. Al recuperar la conexión, preservar el período de incertidumbre.
7. Entregar al responsable una alerta con evidencia, evitar repeticiones del mismo incidente y avisar cuando se resuelva. Verificar la ruta completa con la integración personalizada.

**Siguiente entrega propuesta.** Guardar cada intento de recolección y su resultado, programar lecturas periódicas y detectar fuentes que dejaron de informar. Eso permite distinguir una captura antigua de una señal vigente antes de automatizar las alertas. Medir tiempo de incorporación, cobertura por dimensión, demora de detección y falsas alarmas en el primer piloto.
