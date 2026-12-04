Con base en el estado actual del repositorio y el código inspeccionado, aquí tienes **6 mejoras pertinentes** que atienden distintas necesidades del proyecto conservando intactos los roles, contratos y límites de la Arquitectura Lambda:

---

### 1. Simulador de sensor configurable por línea de comandos (CLI)
- **Categoría / Atributo:** Funcional · Pruebas / Controlabilidad
- **Problema observado:** Aunque el comentario de [data_sources/sensor_simulador.py](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/data_sources/sensor_simulador.py#L9-L11) indica que puede escalar a múltiples pacientes en paralelo, [run_sensor()](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/data_sources/sensor_simulador.py#L29-L82) tiene fijo `patient_id="PACIENTE-100"`, `time.sleep(0.01)` y un bucle `while True` infinito sin cierre ordenado (`flush`/`close`) del productor. Para probar un segundo paciente o enviar un lote acotado de muestras hoy hay que editar el código.
- **Propuesta:** Agregar soporte con `argparse` para `--patient-id`, `--max-samples`, `--interval-seconds` y `--topic`, manteniendo el comportamiento actual si no se pasan argumentos. Validar parámetros, cerrar recursos al terminar y distinguir muestras intentadas de confirmadas.
- **Archivos afectados:** `data_sources/sensor_simulador.py` y pruebas unitarias en `tests/`.
- **Límites preservados:** Conserva el esquema JSON publicado en `ecg_raw` (`patient_id`, `ecg_value`, `timestamp`) y la responsabilidad exclusiva de fuente de datos.
- **Cómo comprobarlo:** Ejecutar pruebas de parseo/límite con un productor falso y una demo enviando un número acotado de muestras para `PACIENTE-200` verificando que el proceso termina limpiamente.

---

### 2. Endpoints de salud diferenciados (`liveness` y `readiness`) en la Serving Layer
- **Categoría / Atributo:** Observabilidad · Confiabilidad
- **Problema observado:** En [serving/query_api.py](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/serving/query_api.py#L39-L44) `psycopg2.connect` no define `connect_timeout`, y en [`/summary`](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/serving/query_api.py#L91-L118) un fallo de PostgreSQL devuelve HTTP `200` con `{"status": "error", "detail": str(e)}`, exponiendo detalles internos y sin distinguir si la API está viva frente a si realmente puede atender consultas.
- **Propuesta:** Añadir `GET /health/live` (indica que el proceso FastAPI responde) y `GET /health/ready` (verifica conexión a PostgreSQL con timeout acotado y disponibilidad de las tablas `cardiac_anomalies` y `vitals_daily_batch`, devolviendo `503 Service Unavailable` y mensaje sanitizado si falla).
- **Archivos afectados:** `serving/query_api.py` y pruebas en `tests/`.
- **Límites preservados:** No modifica `/`, `/realtime`, `/batch`, `/summary` ni `/unified/{patient_id}`; la Serving Layer mantiene su rol de solo lectura sobre PostgreSQL.
- **Cómo comprobarlo:** Probar ambos endpoints con PostgreSQL activo (`200 OK`) y simulando/deteniendo la BD (`503 Service Unavailable` dentro del timeout configurado, sin filtrar credenciales ni trazas).

---

### 3. Resolución portable de rutas independiente del directorio de ejecución
- **Categoría / Atributo:** Portabilidad · Configuración
- **Problema observado:** Varios scripts dependen de ser lanzados exactamente desde la raíz del repositorio por rutas relativas fijas: `DATA_PATH = 'data/raw/100'` en [batch/train_model.py](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/batch/train_model.py#L14), `RECORD_PATH = 'data/raw/100'` en [data_sources/sensor_simulador.py](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/data_sources/sensor_simulador.py#L27) y `DATALAKE_BASE = 'data/datalake'` en [streaming/raw_to_datalake.py](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/streaming/raw_to_datalake.py#L24) (que además ignora `DATALAKE_PATH`, a diferencia de [batch/batch_daily_processor.py](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/batch/batch_daily_processor.py#L20)). Si alguien corre `cd streaming && python raw_to_datalake.py`, los archivos terminan en `streaming/data/datalake/` y la capa Batch nunca los ve.
- **Propuesta:** Resolver las rutas relativas a la raíz del proyecto usando `Path(__file__).resolve().parent.parent` (como ya hace [clean_project.py](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/clean_project.py#L34)) y permitir sobreescribirlas mediante variables de entorno (`DATALAKE_PATH`, `RAW_DATA_PATH`).
- **Archivos afectados:** `batch/train_model.py`, `batch/batch_daily_processor.py`, `streaming/raw_to_datalake.py`, `data_sources/sensor_simulador.py`.
- **Límites preservados:** No cambia la estructura de carpetas (`data/raw`, `data/datalake`) ni el formato JSONL/MIT-BIH.
- **Cómo comprobarlo:** Ejecutar pruebas lanzando los módulos desde la raíz y desde un subdirectorio (usando rutas temporales para escrituras) verificando que resuelven exactamente el mismo destino.

---

### 4. Pruebas unitarias automatizadas para la agregación Batch con datos sintéticos
- **Categoría / Atributo:** Pruebas · Mantenibilidad / Exactitud
- **Problema observado:** El repositorio no tiene suite de pruebas automatizadas (`tests/`). En [batch/batch_daily_processor.py](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/batch/batch_daily_processor.py#L22-L89), la lectura de JSONL, el cálculo de agregaciones (`count`, `mean`, `max`, `min`) y la escritura en PostgreSQL están acoplados en `run_batch_processor()`, lo que impide verificar la lógica de negocio sin levantar toda la infraestructura.
- **Propuesta:** Extraer una función pura de agregación (p. ej. `aggregate_ecg_records(records)`) en `batch/batch_daily_processor.py` y crear pruebas unitarias con `pytest`/`unittest` usando casos sintéticos deterministas (múltiples pacientes, paciente con una sola muestra de valor `0`, archivo vacío/inexistente).
- **Archivos afectados:** `batch/batch_daily_processor.py` (refactor mínimo) y nuevos archivos en `tests/`.
- **Límites preservados:** Se conserva la firma de `run_batch_processor(target_date_str=None)`, el esquema de `vitals_daily_batch` y la ejecución desde `batch/scheduler.py`.
- **Cómo comprobarlo:** Ejecutar `python -m unittest` dentro de `lambda-architecture-python-env` y verificar que los conteos, promedios, mínimos y máximos coincidan con los valores calculados manualmente.

---

### 5. Script de diagnóstico ejecutable del entorno (`tools/doctor.py`)
- **Categoría / Atributo:** Documentación ejecutable · Observabilidad · Portabilidad
- **Problema observado:** El arranque depende de varios prerrequisitos que fallan silenciosamente o con trazas largas si falta alguno: versión Python 3.12, correspondencia entre paquetes de `requirements.txt` y sus imports (`kafka-python-ng` -> `kafka`, `scikit-learn` -> `sklearn`), presencia de `data/raw/100.dat` y `100.hea`, archivo `.env` sin valores placeholder (`tu_usuario_aqui` en [.env.example](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/.env.example#L9-L10)), `batch/mlflow.db` y salud real de Kafka, PostgreSQL, MLflow, Grafana y FastAPI.
- **Propuesta:** Construir `tools/doctor.py` usando solo la biblioteca estándar de Python (con opción `--json` y códigos de salida documentados) que inspeccione SO, intérprete, archivos requeridos, módulos importables y estado real de servicios sin modificar nada ni imprimir secretos.
- **Archivos afectados:** Nuevo `tools/doctor.py` y pruebas en `tests/` simulando prerrequisitos ausentes en un directorio temporal.
- **Límites preservados:** Herramienta de diagnóstico completamente externa al flujo de datos Lambda; no altera ningún componente en ejecución.
- **Cómo comprobarlo:** Ejecutar `python tools/doctor.py` y `python tools/doctor.py --json` en el entorno actual y en un directorio temporal sin `data/raw/100.dat` para verificar la detección de fallos.

---

### 6. Aprovisionamiento declarativo de Grafana como código (*Provisioning*)
- **Categoría / Atributo:** Configuración · Documentación ejecutable · Portabilidad
- **Problema observado:** Aunque [docker-compose.yml](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/docker-compose.yml#L46-L56) ahora persiste `./data/grafana` localmente, esa carpeta está en `.gitignore`. Por ello, cualquier otra persona que clone el repositorio debe recrear manualmente el Data Source PostgreSQL y los dos paneles con sus 3 consultas SQL y overrides descritos en [README.md](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/README.md#L144-L214).
- **Propuesta:** Agregar archivos declarativos bajo `grafana/provisioning/datasources/` y `grafana/provisioning/dashboards/` (con el JSON del dashboard `Medical_IOT`) y montarlos como solo lectura en `/etc/grafana/provisioning/` dentro del servicio `grafana` en `docker-compose.yml`.
- **Archivos afectados:** `docker-compose.yml` y nueva carpeta `grafana/provisioning/`.
- **Límites preservados:** No modifica tablas ni queries de PostgreSQL ni la API; únicamente hace reproducible la capa de visualización desde el primer arranque.
- **Cómo comprobarlo:** Levantar Grafana con un directorio temporal limpio y verificar vía `curl http://localhost:3000/api/datasources` y `/api/search` que tanto la conexión a `PostgreSQL` como el dashboard `Medical_IOT` aparecen configurados automáticamente.
