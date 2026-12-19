# SuperVPipe

**Supervisión de pipelines de datos.**

Una empresa puede tener cientos de pipelines repartidos entre orquestadores, motores, servicios cloud y scripts propios. El equipo que está de guardia necesita saber qué hace cada uno, si entregó lo esperado, qué riesgos tiene y quién puede intervenir.

SuperVPipe reúne esos procesos bajo una misma supervisión. **El equipo conecta sus sistemas una vez. SuperVPipe descubre los pipelines, recoge señales y explica cuáles requieren atención y por qué.** Esa es la promesa del primer producto. Los pipelines siguen en su entorno actual.

## Qué tiene que resolver el MVP

Imaginemos que el informe de ventas de las 12 muestra menos pedidos de lo habitual. El último lote figura como exitoso. En el mismo lugar, el operador debería ver que faltó el turno de las 11, que quedaron claves sin conciliar en el lote anterior y que el equipo de ventas es responsable del proceso. Son dos problemas distintos que requieren investigación.

| Pregunta del operador | Función del producto |
| --- | --- |
| ¿Qué procesos existen y qué hacen? | Descubrirlos, relacionar tareas, motores, entradas y salidas, y distinguir hechos observados de inferencias del código. |
| ¿Está funcionando cada uno? | Supervisar corridas, duración, errores, reintentos y progreso. Mostrar cuándo se recibió la última señal. |
| ¿Se salteó una ejecución? | Comparar el calendario efectivo y sus excepciones con los inicios observados, incluyendo la tolerancia al atraso. |
| ¿Está llegando lo esperado? | Medir frescura, atraso, faltantes y duplicados con controles adecuados al flujo. Mostrar qué evidencia respalda cada diferencia. |
| ¿Qué software está corriendo? | Inventariar versiones efectivas, distinguir dependencias desactualizadas de avisos de seguridad e identificar los despliegues afectados. |
| ¿A quién hay que avisar? | Priorizar incidentes, mostrar evidencia, identificar al responsable y notificar cuando cambie la situación. |

### Integrar una vez, supervisar con reglas comunes

Una integración oficial y una creada por el cliente tienen que poder alimentar el mismo inventario. El adaptador traduce lo que sabe su sistema. SuperVPipe se ocupa de interpretar las señales, mantener el historial, evaluar controles y presentar resultados. Los equipos pueden aportar reglas de negocio y umbrales propios cuando el origen no los expresa.

El resultado incluye la cobertura de cada control. Por ejemplo, si podemos observar corridas pero desconocemos las entradas esperadas, podemos informar que la última corrida terminó bien. La entrega queda sin verificar. Si deja de responder el propio conector, el operador tiene que enterarse.

## Probar el prototipo local

Con Python 3.11 o superior, desde esta carpeta. La demo usa datos sintéticos, una API de Airflow simulada y una exportación de un sistema propio. Los comandos siguientes usan una base separada para las pruebas.

```bash
python3 -m supervpipe --db .inventory/demo.db demo
python3 -m supervpipe --db .inventory/demo.db sync erp --adapter custom --path examples/supervision.json
python3 -m supervpipe --db .inventory/demo.db health
python3 -m supervpipe --db .inventory/demo.db health --alerts-only
python3 -m supervpipe --db .inventory/demo.db health --source erp --json
python3 -m supervpipe --db .inventory/demo.db explain demo ventas_diarias
```

En `erp/pedidos` la última corrida terminó bien. El informe también señala un turno sin inicio registrado y **17 de 1.000 claves sin conciliar**. En `erp/notificaciones` una biblioteca quedó desactualizada y otra tiene un aviso ficticio. Las fichas de Airflow tienen información de ejecución y muestran interrogantes en los controles sin evidencia.

## Qué existe hoy y qué falta

**Implementado en la CLI local.** Descubrimiento de Airflow, importación de OpenLineage, análisis estático, inventario con anotaciones y una entrada JSON para integraciones personalizadas. El comando `health` evalúa cinco controles independientes sobre la última captura, con fecha y responsable. El comando anterior `python3 -m inventory` sigue disponible y utiliza la misma base.

**Pendiente para completar el MVP.** Recolección periódica, historial de capturas, detección de señales vencidas y fallos del conector, calendario automático del orquestador, medición de entrega en fuentes y destinos reales, inventario de paquetes del entorno en ejecución, consulta de avisos de seguridad y notificaciones. Hoy la integración personalizada suministra las expectativas, los recuentos conciliados y la evaluación de los paquetes. El prototipo no realiza un escaneo de vulnerabilidades ni monitorea en segundo plano.

**Después del MVP.** Remediar incidentes, actualizar dependencias, gestionar despliegues y distribuir runtimes mantenidos. El primer producto tiene que ser útil para una empresa que nunca delegue la ejecución.

## Documentación

- [Alcance, diseño y criterios de aceptación del MVP](docs/mvp.md)
- [Crear una integración personalizada y consultar la salud](docs/integraciones.md)
- [Conectar Airflow y entender sus métricas](docs/inventario-airflow.md)
- [Reconstruir tareas, motores y datos con OpenLineage](docs/descubrimiento.md)
- [Analizar Python, pandas, PySpark y SQL](docs/analisis-estatico.md)
- [Visión ampliada y exploración competitiva inicial](docs/vision-ampliada.md)
