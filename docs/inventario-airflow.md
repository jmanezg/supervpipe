# Primer objetivo · Inventario de pipelines existentes en Airflow

**Prueba de valor.** Con permisos de lectura sobre una instalación de Airflow, un ingeniero que acaba de llegar al equipo debería poder encontrar qué procesos tiene a cargo, describir para qué sirven y detectar cuáles merecen una revisión. El equipo sigue desarrollando y ejecutando sus DAGs como hasta ahora.

## Qué entendemos por integrar

1. **Conectar una fuente.** Identificar la instalación con un alias estable, por ejemplo `produccion`. La visibilidad depende de la cuenta que lee.
2. **Descubrir.** Enumerar los DAGs visibles, incluidos los pausados y los que no tuvieron actividad en la ventana. Leer las ejecuciones por separado. Un proceso sin actividad sigue formando parte del inventario.
3. **Describir y organizar.** Usar las etiquetas, los propietarios, el horario y la descripción disponibles. Permitir que alguien agregue el dominio, un responsable operativo y una descripción del resultado que espera el negocio. Consultar por fuente, dominio, responsable o etiqueta.
4. **Medir.** Derivar las estadísticas de corridas observadas con una ventana y un denominador explícitos. Mostrar el momento de la captura y los datos faltantes.
5. **Volver a sincronizar.** Reemplazar la observación local de esa fuente sin duplicar corridas ni perder las anotaciones. Ningún paso modifica Airflow.

### Identidad y alcance

La primera unidad observable es el DAG. Su identidad local es el par **alias de instalación y dag_id**. La corrida agrega el `dag_run_id`. El mismo DAG en pruebas y producción aparece en dos fichas. La relación entre esas fichas es una decisión que el equipo puede confirmar más adelante.

Un DAG puede lanzar otro DAG, un trabajo Spark o varias cargas independientes. Hasta conocer esas relaciones, contamos DAGs observados. No inferimos la cantidad de pipelines de negocio. Un cambio de nombre crea otra identidad en esta versión.

La ficha conserva por separado lo que Airflow informó (`observed`), lo que agregó el equipo (`annotations`) y lo que se calculó (`stats`). Los datos locales prevalecen al mostrar responsable y descripción. Pasar una cadena vacía a una anotación permite volver al valor informado por la fuente. La organización local nunca modifica los propietarios en Airflow.

## Probar el flujo

Desde la raíz del proyecto, con Python 3.11 o superior y su biblioteca estándar. La demo de fecha fija se ejecuta sin red. Usar la misma base en todos los comandos permite comprobar la persistencia.

```bash
python3 -m inventory demo
python3 -m inventory list
python3 -m inventory annotate demo ventas_diarias --domain comercial --owner analytics --description "Pedidos consolidados para el cierre diario"
python3 -m inventory list --domain comercial
python3 -m inventory show demo ventas_diarias
python3 -m inventory demo
python3 -m inventory list --owner analytics --tag ventas --json
```

En la demo, `ventas_diarias` tiene dos éxitos y un fallo, aunque su última corrida haya sido exitosa. `stock` tiene una ejecución en curso y todavía carece de tasa de éxito. `legacy` está pausado y no tiene corridas en la ventana. La segunda importación conserva el dominio y la descripción del equipo.

## Conectar una instalación

Usar una cuenta con acceso de lectura a DAGs y corridas. En modo básico el adaptador hace dos consultas lógicas paginadas mediante GET, a `/dags` y a `/dags/~/dagRuns`. El comodín permite consultar varias definiciones en una sola operación. Las referencias del diseño son las APIs de [Airflow 2](https://airflow.apache.org/docs/apache-airflow/2.10.0/stable-rest-api-ref.html) y [Airflow 3](https://airflow.apache.org/docs/apache-airflow/stable/stable-rest-api-ref.html), junto con las implementaciones de [corridas en 2.10.5](https://github.com/apache/airflow/blob/2.10.5/airflow/api_connexion/endpoints/dag_run_endpoint.py) y [corridas en 3.1.0](https://github.com/apache/airflow/blob/3.1.0/airflow-core/src/airflow/api_fastapi/core_api/routes/public/dag_run.py).

Para [Airflow 3 con JWT](https://airflow.apache.org/docs/apache-airflow/stable/security/api.html), usar un token ya emitido por la instalación. Ejemplo para Bash con una dirección ficticia.

```bash
read -rs -p "Token de Airflow " AIRFLOW_TOKEN
AIRFLOW_TOKEN="$AIRFLOW_TOKEN" python3 -m inventory sync produccion --url https://airflow.example.org/api/v2 --days 7
unset AIRFLOW_TOKEN
python3 -m inventory list --source produccion
```

Para una instalación de Airflow 2 que acepte HTTP Basic, usar la URL terminada en `/api/v1` y la variable `INVENTORY_AIRFLOW_BASIC` con el valor `usuario:contraseña` en lugar del token. El adaptador admite acceso sin credenciales si el servidor lo permite. No implementa inicio de sesión interactivo, renovación de tokens ni autenticación específica de proveedores cloud.

Los resultados quedan en `.inventory/catalog.db`, una base SQLite local excluida de Git. Se puede separar cada ensayo con `python3 -m inventory --db otra.db ...`. El prototipo almacena metadatos en claro, incluidos nombres, descripciones e identificadores de ejecución. No guarda el encabezado de autenticación, el código de los DAGs, logs ni el campo `conf` de las corridas.

## Qué significan los indicadores

| Indicador | Definición |
| --- | --- |
| Ventana | Corridas con inicio efectivo entre el instante de consulta menos N días y el instante de consulta, ambos inclusive, en UTC. Incluye ejecuciones manuales y reprocesos. |
| Última | Estado de la corrida de inicio más reciente dentro de la ventana. El estado de pausa del DAG se muestra aparte. |
| OK, fallos y en curso | Cantidades con estado `success`, `failed` y `running`. Una corrida sin comienzo efectivo no entra en la ventana. |
| Éxito | Éxitos divididos por éxitos más fallos. Sin corridas terminadas queda indefinido. |
| P95 | Percentil por rango más próximo hacia arriba de la duración en segundos de éxitos y fallos con tiempos válidos. Con tres muestras es el máximo. La ficha indica la cantidad de muestras. |
| Último éxito | Fin más reciente de una corrida exitosa iniciada en la ventana. No mide frescura de los datos. |

Un 403 en la primera página de corridas deja la ficha sin estadísticas y con aviso de acceso denegado. Un fallo de red o una paginación detectada como incompleta cancela la actualización. Una respuesta filtrada por permisos puede parecer completa. Hay que comparar el inventario con la misma cuenta de Airflow. Las consultas sucesivas no forman una transacción en el origen.

## Límites y siguiente validación

La captura se inicia con `sync`. Se guarda la última ventana por instalación, sin histórico de capturas, y se procesa en memoria. Si un DAG desaparece de la respuesta, deja de estar visible. Sus notas permanecen locales. La primera prueba en un entorno grande debería usar una ventana corta y medir volumen, tiempo y cantidad de solicitudes.

La validación automatizada usa un servidor HTTP simulado. Ejecutar `python3 -m unittest discover -s tests -v`. Queda pendiente contrastar el resultado con una instalación real, usando la misma identidad, ventana y tipos de corrida. Comparar al menos un DAG pausado, uno con fallo, uno activo y uno sin corridas recientes.

La opción `--structure` amplía el descubrimiento a las tareas y dependencias de cada DAG. [Cómo explicar un pipeline con Airflow y OpenLineage](descubrimiento.md) muestra cómo vincular ejecuciones externas y cuándo se conocen sus entradas y salidas. Para medir calidad o frescura sigue haciendo falta evidencia específica del resultado.
