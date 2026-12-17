# Cómo reconstruimos lo que hace un pipeline

Una misma operación puede estar descrita en varios sistemas. El orquestador conoce el orden de las tareas, el motor sabe qué procesó y el equipo sabe para qué sirve. El inventario conserva esas tres perspectivas. Se puede empezar con una sola.

## Recorrido de la demo

Desde la raíz del proyecto, con Python 3.11 o superior y sin acceso de red, ejecutar estos comandos.

```bash
python3 -m inventory demo
python3 -m inventory explain demo ventas_diarias
python3 -m inventory explain demo ventas_diarias --json
```

La demo usa respuestas simuladas y un [archivo local de eventos sintéticos](../inventory/example.jsonl). Las flechas continuas del diagrama representan el orden declarado y las punteadas representan relaciones informadas por las ejecuciones de ejemplo.

```mermaid
flowchart LR
    A["preparar"] --> B["consolidar"]
    B --> C["publicar"]
    B --> D["validar"]
    B -.->|lanza| E["Spark · consolidar_pedidos"]
    F["PostgreSQL · ventas.public.pedidos"] -.->|entrada| E
    E -.->|salida| G["S3 · demo-lake/ventas/diarias"]
```

La tarea `consolidar` debe preceder a `publicar` y `validar`. Sigue abierta la pregunta de qué leen estas dos últimas tareas. El hecho de que se ejecuten después de Spark no prueba que consuman su salida. Tampoco demuestra que el resultado cumpla una regla de negocio.

El [análisis estático de código](analisis-estatico.md) agrega otra fuente de evidencia a los recorridos siguientes. Se puede usar de forma independiente o adjuntar sus hallazgos a pasos identificados.

## Tres maneras de usarlo

### 1. Solo la API del orquestador

```bash
python3 -m inventory sync prod --url https://airflow.example.org/api/v2 --structure
python3 -m inventory explain prod ventas_diarias
```

Usar la [autenticación y URL de la instalación](inventario-airflow.md). La opción `--structure` agrega una consulta GET por DAG visible a `/dags/{dag_id}/tasks`. Se mantiene opcional por el costo de consultar instalaciones grandes. Se consideran las respuestas de [Airflow 2](https://github.com/apache/airflow/blob/2.10.5/airflow/api_connexion/schemas/task_schema.py) y [Airflow 3](https://github.com/apache/airflow/blob/3.1.0/airflow-core/src/airflow/api_fastapi/core_api/datamodels/tasks.py).

Se leen los identificadores, las dependencias posteriores y el tipo del operador. Un tipo conocido da un indicio sobre la tecnología. Un operador personalizado conserva su nombre. El adaptador no ejecuta código del DAG ni guarda parámetros, documentos de tareas o textos SQL.

Una denegación de acceso o una definición ausente se registra por separado para ese DAG. Un sucesor faltante genera una advertencia. Una respuesta truncada, un error del servidor o una tarea repetida cancela la captura antes de guardar. Las bases anteriores siguen siendo legibles. En cada sincronización se reemplaza la captura de esa fuente, por lo que hay que repetir las opciones de estructura y eventos para volver a incluirlas.

### 2. Orquestador y evidencia de ejecución

```bash
python3 -m inventory sync prod --url https://airflow.example.org/api/v2 \
  --events eventos.jsonl --namespace mi-airflow
python3 -m inventory explain prod ventas_diarias --json
```

Los eventos activan la lectura de tareas. El archivo tiene un objeto JSON por línea. Se procesa el subconjunto de RunEvents de OpenLineage de tipo `COMPLETE`. La implementación no requiere levantar un servidor de linaje.

1. Construir el nombre esperado de cada tarea según la [convención del proveedor de Airflow](https://airflow.apache.org/docs/apache-airflow-providers-openlineage/stable/_api/airflow/providers/openlineage/plugins/macros/index.html), `dag_id.task_id`. Exigir coincidencia exacta de namespace y nombre. Si dos combinaciones visibles producen el mismo nombre, advertir y dejar ambas sin atribuir.
2. Elegir el evento completo más reciente de cada job según `eventTime`. El archivo puede estar desordenado. Conservar el identificador y la fecha. Esta selección es independiente de la ventana de métricas de Airflow.
3. Seguir los enlaces de [parent](https://openlineage.io/docs/spec/facets/run-facets/parent_run/) cuyo namespace, job y runId coincidan con la ejecución padre. Si falta su evento completo, no adjudicarle los hijos. Esta regla también permite seguir procesos anidados.
4. Mostrar por ejecución el [motor informado](https://openlineage.io/docs/spec/facets/run-facets/processing_engine/) y los [datasets](https://openlineage.io/docs/spec/naming/) publicados en inputs y outputs. Se descartan campos no utilizados y se quitan credenciales de URL, consultas y fragmentos al presentar los identificadores de datos. Los nombres operativos aún pueden ser sensibles.

Un evento de tarea se vincula con la definición por nombre. **No se ha verificado que todas las tareas correspondan a la misma corrida del DAG ni a la misma revisión de código**. El vínculo entre una ejecución padre y su hija sí exige el runId. Los eventos `START`, los resultados parciales y los campos que solo aparecen fuera de `COMPLETE` quedan fuera. La falta de evidencia no demuestra ausencia de lecturas o escrituras.

### 3. Eventos de otro stack sin Airflow

```bash
python3 -m inventory sync motores --adapter openlineage \
  --events inventory/example.jsonl --namespace demo-spark
python3 -m inventory explain motores consolidar_pedidos
python3 -m inventory annotate motores consolidar_pedidos --domain ventas
python3 -m inventory list --domain ventas
```

Aquí cada job con un evento completo en el namespace elegido genera una ficha independiente. Un proceso hijo puede aparecer también al explicar a su padre en otra fuente. El catálogo no fusiona fichas por coincidencia de nombres. Con una muestra de éxitos no hay denominador válido para calcular la tasa de éxito, de modo que se muestra sin historial.

## Cómo agregar otra integración

El [registro de adaptadores](../inventory/adapters.py) asocia un nombre con una función que recibe las opciones de descubrimiento y devuelve un origen estable junto con una captura. El [contrato compartido](../inventory/contract.py) aporta los valores para capacidades ausentes. El [modelo de estructura](../inventory/structure.py) separa los pasos y el orden de control de los eventos, operaciones externas y datasets. El almacenamiento y las consultas desconocen los endpoints y operadores de Airflow.

Por ejemplo, para una herramienta que exporta una definición estática, el adaptador puede construir una ficha mínima con este contrato.

```python
from inventory.adapters import ADAPTERS
from inventory.contract import pipeline, snapshot
from inventory.structure import Step, Structure

def read_export(options):
    graph = Structure(
        provider="Ejemplo",
        steps=[Step("extraer"), Step("publicar")],
        precedes=[("extraer", "publicar")],
    )
    item = pipeline({"description": "Entrega de pedidos"}, graph)
    return "ejemplo:produccion", snapshot({"pedidos": item})

ADAPTERS["ejemplo"] = read_export
```

La función debe registrarse al iniciar el proceso, antes de construir la CLI. Para hacerla permanente, incorporarla al registro en el código. Si el proveedor necesita parámetros nuevos, también se extienden `Discovery` y la CLI. El registro actual vive en Python y no busca complementos instalados.

Un lector de evidencia complementaria solo necesita implementar `match(namespace, job)` y devolver ejecuciones normalizadas. La convención de nombres pertenece al adaptador que conoce las definiciones. Así otro orquestador puede correlacionar por su propio identificador. Ver [pruebas de integración y extensión](../tests/test_structure.py).

## Alcance de la validación

Ejecutar `python3 -m unittest discover -s tests -v`. Las pruebas de HTTP utilizan un servidor simulado en la interfaz local. Incluyen los dos formatos de URL, datos desconocidos, respuestas parciales, uniones ambiguas, corridas distintas, duplicados y un adaptador adicional de prueba. Queda pendiente contrastar un DAG y sus eventos reales con los registros de su motor. El resultado describe la topología y la evidencia operativa disponible. No interpreta la lógica arbitraria de Python, SQL o Spark.
