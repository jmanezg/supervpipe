# SuperVPipe · Integraciones personalizadas y controles de salud

Un equipo puede integrar su sistema desde cualquier lenguaje que produzca un archivo JSON. El proceso externo lee la fuente y exporta señales. SuperVPipe valida la captura y la incorpora al mismo inventario que Airflow, OpenLineage y los archivos de código. La CLI calcula el estado al consultar `health`.

## Contrato de intercambio v1

La entrada mínima permite empezar por el descubrimiento.

```json
{
  "schema_version": 1,
  "namespace": "mi-sistema-produccion",
  "observed_at": "2026-12-17T12:00:00Z",
  "pipelines": [
    {"id": "facturacion", "owner": "finanzas", "description": "Emite la facturación diaria"}
  ]
}
```

Guardar una captura de este formato en un archivo local y pasar su ruta a `--path`. Para usar el [ejemplo completo incluido](../examples/supervision.json), ejecutar desde la raíz del proyecto lo siguiente.

```bash
python3 -m supervpipe --db .inventory/demo.db sync erp --adapter custom --path examples/supervision.json
python3 -m supervpipe --db .inventory/demo.db health --source erp
python3 -m supervpipe --db .inventory/demo.db health --source erp --json
python3 -m supervpipe --db .inventory/demo.db show erp pedidos
```

- `namespace` identifica la instalación. Mantenerlo estable aunque cambie el nombre del archivo. Cada `id` debe ser único en la captura. El alias local, por ejemplo `erp`, queda asociado al origen.
- `observed_at` es la fecha de la evidencia en el origen. Todas las fechas requieren zona horaria. El operador debe verificar esa fecha antes de tomar decisiones. La vista actual no caduca automáticamente los datos.
- Cada captura debe enumerar todos los pipelines visibles de esa fuente. Una importación válida sustituye la captura previa y mantiene las anotaciones por alias e identificador. La versión inicial rechaza listas vacías. Un archivo atrasado puede reemplazar una captura más reciente.
- Cada pipeline puede incluir `owner`, `description` y `tags` como lista de etiquetas. Omitir las señales desconocidas. No incluir credenciales, payloads o datos personales. La base SQLite local almacena los campos admitidos en claro.

## Señales opcionales

| Señal | Qué exportar | Qué evalúa SuperVPipe |
| --- | --- | --- |
| Ejecuciones | `history_since` en la raíz y `runs` en **cada** pipeline, con todas las corridas iniciadas desde ese instante hasta `observed_at`. Cada una lleva `id`, `start` y `state`. Para `success` o `failed` se exige `end`. Para `running` se omite. | Estado de la última corrida iniciada y métricas de la ventana en el inventario. Usar una lista vacía solo si consta que no hubo corridas. |
| Calendario | `expected_runs` por pipeline. Cada turno contiene el mismo `id` que tendría la corrida y un `deadline` de inicio con la tolerancia ya aplicada. Incluir solo turnos cuya ventana de inicio está cubierta por el historial. | Compara por ID los turnos vencidos con los inicios registrados. Distingue un inicio tardío de uno ausente. La integración calcula el calendario y excluye pausas o excepciones. |
| Entrega | `delivery` con `start`, `end`, `closed`, `expected_unique` y `matched_unique`. El último valor cuenta **claves esperadas que aparecieron en destino**, sin duplicarlas. | Resta las claves coincidentes de las esperadas solo al cierre. Una ventana abierta queda pendiente. Si no se esperaba ninguna clave, la cobertura queda indeterminada. |
| Versiones | `packages` con `name` y `version` de cada paquete observado en el despliegue. Incluir `outdated` si el integrador evaluó su vigencia. | Enumera los paquetes marcados como desactualizados. No compara versiones por su cuenta. |
| Seguridad | `advisories` en cada paquete, con los identificadores de los avisos aplicables que reporta el integrador. Una lista vacía expresa una revisión sin hallazgos. Omitir el campo indica que falta la evaluación. | Muestra los avisos informados y señala paquetes sin evaluar. Los resultados dependen del inventario y la revisión aportados por el origen. |

La conciliación supone que el integrador conoce la correspondencia de claves y las exclusiones válidas de cada transformación. Restar mensajes recibidos y escritos puede dar resultados engañosos si el pipeline filtra, agrupa, descarta duplicados o reintenta. La versión inicial recibe los recuentos agregados y no accede a los mensajes.

## Cómo leer el informe

- **OK** indica que el control evaluado pasó dentro de la evidencia suministrada.
- **▲ Alerta** indica un hallazgo concreto. Se muestra el pipeline, el responsable si se conoce y el motivo.
- **En curso** indica una ejecución activa al momento de la captura. **En espera** indica un plazo o una ventana abiertos.
- **—** indica información insuficiente. En terminales angostas se omiten esos controles. La vista JSON detalla el motivo para cada control.

Los pipelines con alertas aparecen primero. El detalle agrupa los hallazgos por pipeline y muestra su responsable. Usá `health --alerts-only` para ver únicamente los pipelines afectados. El filtro funciona junto con `--source` y `--json`. El resumen refleja la selección.

Los comandos `health` y `list` ajustan el formato al ancho de la terminal. Para verlos sin color, agregá `--no-color` al comando o definí la variable de entorno `NO_COLOR`. Al redirigir la salida, los colores se desactivan automáticamente.

No se asigna una puntuación global. Una ejecución exitosa puede coexistir con un turno ausente. Un aviso de seguridad puede corresponder a una dependencia que el equipo mantiene al día. Los avisos y bibliotecas del ejemplo son ficticios.

Para integraciones que necesiten descubrir tareas o reconstruir relaciones, el [contrato Python](descubrimiento.md#cómo-agregar-otra-integración) permite aportar estructuras más ricas. El intercambio JSON v1 se concentra en identificación y supervisión.
