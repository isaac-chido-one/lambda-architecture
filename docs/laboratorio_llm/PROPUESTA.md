# Propuesta de mejora · Diagnóstico ejecutable del entorno (`tools/doctor.py`)

- **Rama y commit de partida:** `master` (`1aeb489`, tras fusionar `isaac-r-improvement`)
- **Estado actual:** **Implementada y verificada** en Linux Mint 21 (anfitrión y contenedor `lambda-architecture-python-env` con Python 3.12.16).

---

## 1. Problema y evidencia

Arrancar y depurar el proyecto **Medical IoT (Arquitectura Lambda)** depende de múltiples prerrequisitos distribuidos entre el sistema anfitrión y los contenedores Docker:

- Versión estricta de **Python 3.12** (extensiones binarias C de `wfdb`, `numpy` y `scikit-learn`; el anfitrión Linux Mint 21 trae `Python 3.10.12`).
- Restricciones de dependencias que difieren entre nombre de paquete `pip` y módulo importado (`kafka-python-ng` → `kafka`, `scikit-learn` → `sklearn`, `psycopg2-binary` → `psycopg2`, `python-dotenv` → `dotenv`) y la incompatibilidad observada de `pandas >= 3.0` con `wfdb==4.1.2` (`TypeError: unhashable type: 'ArrowStringArray'`).
- Archivos requeridos en disco: `docker-compose.yml`, `requirements.txt`, `data/raw/100.dat`, `data/raw/100.hea`, `.env` (que al copiarse desde `.env.example` contiene placeholders `tu_usuario_aqui` / `tu_password_aqui`) y `batch/mlflow.db` (donde un montaje directo de Docker sin archivo previo puede crear un directorio vacío por error).
- Servicios de infraestructura (Kafka, PostgreSQL, MLflow, Grafana) y proceso de Serving Layer (FastAPI), donde **un puerto TCP publicado por Docker puede aceptar conexiones aunque el proceso interno no responda** (evidenciado en pruebas reales con `localhost:8000` devolviendo `Connection reset by peer` cuando `query_api.py` está detenido).

Sin una herramienta dedicada, cada fallo solo se descubre de forma reactiva al ejecutar los scripts del pipeline y leer trazas largas.

---

## 2. Atributo de calidad y escenario

- **Atributo de calidad principal:** **Observabilidad / Diagnosticabilidad** (y secundariamente **Portabilidad** y **Documentación ejecutable**).

| Elemento del escenario | Definición |
|---|---|
| **Fuente** | Estudiante o integrante del equipo antes de ejecutar el pipeline o al diagnosticar un fallo de arranque. |
| **Estímulo** | Ejecuta `python tools/doctor.py` (o con `--json`) desde la raíz del repositorio o desde cualquier otro directorio. |
| **Entorno** | Anfitrión Linux o contenedor Docker `lambda-architecture-python-env` (`python:3.12`), con infraestructura levantada, parcialmente levantada o apagada. |
| **Elemento afectado** | Módulo auxiliar `tools/doctor.py` (solo lectura sobre archivos locales, intérprete, Docker y endpoints de red). |
| **Respuesta** | Evalúa entorno, archivos requeridos, módulos Python, Docker/Compose y servicios; reporta estado (`OK`, `WARN`, `FAIL`, `SKIP`), acción sugerida y límites no comprobados, sin modificar el sistema ni exponer secretos de `.env`. |
| **Medida de respuesta** | Completa en tiempo acotado (`--timeout`, por defecto `2.0s` por comprobación de red/Docker), devuelve código de salida `0` sin `FAIL` o `1` con `FAIL`, y su salida `--json` coincide exactamente con el resumen legible. |

---

## 3. Alternativas evaluadas y decisión

| Alternativa | Ventajas | Desventajas |
|---|---|---|
| **Opción A (Elegida): Script `tools/doctor.py` en biblioteca estándar de Python con `--json` y pruebas en `tests/test_doctor.py`** | Cero dependencias externas (corre tanto en el anfitrión sin `venv` como en el contenedor Python 3.12); reutilizable en cualquier SO; salida legible y estructurada (`--json`); verificable con pruebas unitarias aisladas. | Al usar solo biblioteca estándar, para Kafka y PostgreSQL solo comprueba conectividad TCP y no protocolo nativo (límite que queda declarado explícitamente). |
| **Opción B: Checklist manual en Markdown o script Bash acoplado a Linux (`curl`, `nc`, `jq`)** | Implementación inicial más corta. | No es portable a Windows/PowerShell, depende de binarios externos (`nc`, `jq`), no verifica módulos importables de Python ni es fácil de probar con dobles unitarios. |

- **Elección:** **Opción A (`tools/doctor.py`)**, confirmada por el usuario (Propuesta 5) por ser autónoma, portable, de solo lectura y sin impacto sobre los componentes del pipeline Lambda.
- **Consecuencias:** Cualquier integrante puede diagnosticar su entorno en un solo comando antes de levantar los procesos; las limitaciones de alcance (como TCP vs. salud interna en Kafka/PostgreSQL) quedan visibles en cada ejecución.

---

## 4. Alcance, exclusiones y contratos preservados

- **Dentro del alcance (implementado):**
  - `tools/doctor.py`: diagnóstico de solo lectura con soporte `--json`, `--root`, `--timeout`, `--require-services` y `--skip-services`, y códigos de salida documentados (`0`, `1`, `2`).
  - `tests/test_doctor.py`: 8 pruebas unitarias que validan detección de prerrequisitos ausentes en directorio temporal, `batch/mlflow.db` como directorio, ausencia de fuga de secretos de `.env`, detección de `pandas >= 3.0`, distinción entre Docker no instalado y daemon inaccesible, separación entre puerto TCP abierto y error HTTP, e independencia del directorio de trabajo (`CWD`).
- **Exclusiones explícitas:**
  - No instala paquetes ni repara configuraciones automáticamente.
  - No modifica ningún archivo de aplicación ni infraestructura (`data_sources/`, `streaming/`, `batch/`, `serving/`, `docker-compose.yml`, `requirements.txt`).
  - No realiza consultas SQL ni publica/consume mensajes en Kafka.
- **Contratos e interfaces preservados:**
  - Tópico Kafka `ecg_raw` y esquema JSON (`patient_id`, `ecg_value`, `timestamp`).
  - Formato y particionado del Data Lake (`data/datalake/YYYY-MM-DD/raw_ecg.jsonl`).
  - Tablas PostgreSQL (`cardiac_anomalies`, `vitals_daily_batch`) y modelo `model_ecg` en MLflow.
  - Endpoints REST de `serving/query_api.py` (`/`, `/realtime`, `/batch`, `/summary`, `/unified/{patient_id}`).

---

## 5. Efecto en las vistas arquitectónicas

- **Vista estática:** Se incorporan dos módulos auxiliares desacoplados (`tools/doctor.py` y `tests/test_doctor.py`) que únicamente inspeccionan archivos locales, metadatos del intérprete y endpoints HTTP/TCP en modo solo lectura. **No cambian** las responsabilidades ni dependencias entre Ingesta, Speed Layer, Batch Layer y Serving Layer.
- **Vista física:** **Sin cambios en el despliegue.** No se añaden contenedores, puertos ni volúmenes en `docker-compose.yml`; el script se ejecuta indistintamente en el anfitrión o dentro de `lambda-architecture-python-env`.
- **Vista dinámica:** **Sin cambios en el recorrido de datos del escenario Lambda.** Se añade únicamente un flujo auxiliar bajo demanda previo a la ejecución o durante depuración.

---

## 6. Criterios de aceptación y estado de verificación

| Criterio observable | Cómo se comprobó | Estado |
|---|---|---|
| Detecta prerrequisitos ausentes (`data/raw/100.dat`, `.env`) sin borrar archivos reales. | `unittest` sobre directorio temporal (`test_missing_prerequisites_detected_in_temp_dir`). | **Verificado (`OK`)** |
| Detecta `batch/mlflow.db` creado erróneamente como directorio y `pandas >= 3.0`. | `unittest` (`test_mlflow_db_as_directory_reports_fail`, `test_pandas_v3_detected_as_fail`). | **Verificado (`OK`)** |
| No imprime ni serializa valores secretos de `.env`. | `unittest` (`test_env_never_leaks_secret_values`) + inspección de salida real. | **Verificado (`OK`)** |
| Distingue "Docker no instalado" de "daemon inaccesible" y "puerto abierto" de "salud HTTP". | `unittest` + ejecución real en anfitrión (detectó `localhost:8000` abierto con `Connection reset by peer` como `FAIL`). | **Verificado (`OK`)** |
| Resuelve rutas desde la raíz del proyecto sin depender del directorio actual (`CWD`) y `--json` coincide con la salida legible. | `unittest` + `docker exec -w /tmp lambda-architecture-python-env python /app/tools/doctor.py --json`. | **Verificado (`OK`)** |
