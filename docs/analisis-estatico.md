# Descubrir operaciones desde el código

El adaptador `code` inspecciona archivos locales de Python, pandas, PySpark y SQL. Puede trabajar sin un orquestador ni eventos. Cada hallazgo se guarda en `step.analysis` con el archivo, la línea, la operación, el tipo de acceso y el dataset identificable o el motivo de incertidumbre. Los eventos de ejecución permanecen en `step.executions`.

## Prueba local

El entorno `.venv` del proyecto ya incluye SQLGlot para SQL independiente y embebido. Para recrearlo en otra máquina, usar `uv venv --python 3.12 .venv` y `uv pip install --python .venv/bin/python -r requirements-code.txt`. No hace falta instalar Spark, pandas ni los paquetes de los archivos inspeccionados.

Desde la raíz del proyecto se pueden importar los tres ejemplos y explorar las fichas.

```bash
.venv/bin/python -m inventory sync ejemplos --adapter code --path examples/code
.venv/bin/python -m inventory list --source ejemplos
.venv/bin/python -m inventory explain ejemplos consolidar.py
.venv/bin/python -m inventory explain ejemplos resumen.sql --json
.venv/bin/python -m inventory explain ejemplos clientes.py
```

| Archivo | Resultado que permite verificar |
| --- | --- |
| [consolidar.py](../examples/code/consolidar.py) | La línea 8 carga `public.pedidos` vía JDBC con indicio de PostgreSQL. La línea 10 filtra datos y la 11 declara una escritura Parquet en S3. |
| [resumen.sql](../examples/code/resumen.sql) | Las tablas de entrada son `raw.pedidos` y `raw.clientes`. La salida es `analytics.resumen`. El alias de la cláusula WITH queda dentro de la consulta. |
| [clientes.py](../examples/code/clientes.py) | Se resuelve el archivo CSV a partir de una constante. El destino de Parquet depende del entorno y queda pendiente. |

Una fuente de código acepta un archivo o recorre un directorio. Cada archivo compatible es un **candidato** con identidad relativa a la raíz, aunque sea una biblioteca o una prueba. No equivale necesariamente a un pipeline desplegado. El adaptador ignora enlaces simbólicos durante el recorrido, directorios ocultos y algunas carpetas de dependencias y compilación. No interpreta `.gitignore`. Conviene seleccionar una carpeta específica de procesos. Cada sincronización reemplaza la captura de ese alias y conserva las anotaciones.

## Vincular el código a una tarea conocida

```bash
.venv/bin/python -m inventory demo --bindings examples/bindings.json
.venv/bin/python -m inventory explain demo ventas_diarias
```

El [mapeo de ejemplo](../examples/bindings.json) indica qué archivo corresponde al paso `consolidar` del pipeline `ventas_diarias`. La ruta es relativa al directorio del JSON. Para evitar mezclar procesos homónimos, las claves del pipeline y el paso deben existir exactamente en la fuente seleccionada. Se admite un archivo por paso. Las rutas absolutas, las que salen del directorio y las que atraviesan enlaces se rechazan.

En una fuente Airflow, agregar `--bindings ruta/mapa.json` al comando `sync` activa la consulta de tareas. Se puede combinar con `--events` y `--namespace`, o usar el mapeo al importar OpenLineage directamente. Repetir el mapeo en cada captura que deba incluir el código. Un mapeo inválido detiene la sincronización antes de guardar.

El operador indica qué tecnología espera usar. El código indica lo que podría hacer. El evento indica lo que publicó el motor durante una ejecución. El mapeo es una afirmación del usuario. Por ahora no se verifica que el archivo local coincida con el artefacto desplegado.

## Qué analiza

- **Python y pandas.** Se recorre el árbol sintáctico de Python sin ejecutar módulos, importar paquetes del proyecto ni consultar las variables de entorno del script. Se buscan aperturas de archivos, métodos de lectura y escritura de pandas, operaciones como deduplicación y consultas SQL literales. Se resuelven algunas asignaciones directas, concatenaciones y cadenas interpoladas con valores constantes.
- **PySpark.** Se reconocen cadenas habituales de lectura y escritura, JDBC, archivos, tablas y algunas transformaciones. Los identificadores de tabla sin conexión verificable se conservan con el namespace genérico `table`. Un prefijo JDBC reconocido aporta el tipo de base, sin guardar la URL de conexión.
- **SQL.** SQLGlot analiza el árbol de cada sentencia. Se separan objetivos de escritura de relaciones de entrada y se consideran los alcances de los CTE. Se reconocen consultas, INSERT, CREATE TABLE o VIEW, UPDATE, DELETE y MERGE. Las lecturas de una tabla que también se modifica pueden quedar implícitas. En SQL embebido la ubicación apunta a la llamada de Python. Las transformaciones SQL señalan la primera expresión identificable de su cláusula.

### Límites de interpretación

El análisis es heurístico. Una rama inactiva puede producir hallazgos y un método de otra biblioteca con el mismo nombre puede confundirse con pandas o Spark. No se resuelven llamadas arbitrarias, macros, imports entre archivos, parámetros de despliegue ni el recorrido completo de cada columna. Las líneas siguen el orden del archivo, no implican dependencias de control. Una operación no reconocida puede pasar inadvertida incluso si hay otros hallazgos. Una referencia dinámica identificada queda marcada como parcial.

La base local guarda rutas y nombres de recursos en claro. Los analizadores evitan guardar texto de consultas, retiran parámetros y credenciales de las URL de datos reconocidas y conservan solo el tipo de JDBC conocido. Los nombres y rutas aún pueden contener datos sensibles. Procesar únicamente fuentes autorizadas.

## Extender el análisis

Para sumar otro lenguaje, implementar una función que reciba texto y devuelva una lista de `Finding` del [modelo común](../inventory/structure.py). Registrarla por extensión en [ANALYZERS](../inventory/static/__init__.py). El recorrido, la integración con tareas existentes, SQLite y el comando `explain` son compartidos. Para una biblioteca de Python se pueden agregar reglas al [lector del AST](../inventory/static/python.py) y reutilizar el [analizador SQL](../inventory/static/sql.py) cuando corresponda.

La suite completa se ejecuta con `.venv/bin/python -m unittest discover -s tests -v`. Para probar solo el análisis sin abrir sockets, usar `.venv/bin/python -m unittest discover -s tests -p test_static.py -v`.
