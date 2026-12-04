# Registro de pruebas y comprobaciones · `tools/doctor.py`

- **Fecha de ejecución:** 3 de diciembre de 2026
- **Rama y commit base:** `master` (`1aeb489`) + archivos nuevos `tools/doctor.py` y `tests/test_doctor.py`
- **Entornos probados:**
  1. **Anfitrión Linux:** Linux Mint 21 (`Linux 5.15.0-204-generic x86_64`), Python `3.10.12` (`/usr/bin/python3`), Docker `29.10.1`, Docker Compose `v2.10.2`.
  2. **Contenedor Docker (`lambda-architecture-python-env`):** Linux `x86_64`, Python `3.12.16` (`/app/venv/bin/python`), con contenedores `zookeeper`, `kafka`, `postgres`, `mlflow`, `grafana` y `python-env` en ejecución (`serving/query_api.py` detenido).

---

## 1. Suite de pruebas unitarias (`tests/test_doctor.py`)

### Casos cubiertos
1. `test_missing_prerequisites_detected_in_temp_dir`: verifica en un directorio temporal que la ausencia de `requirements.txt`, `data/raw/100.dat`, `data/raw/100.hea` y `.env` genera `FAIL`, mientras `batch/mlflow.db` ausente genera `WARN`.
2. `test_mlflow_db_as_directory_reports_fail`: verifica que `batch/mlflow.db` creado como directorio (error frecuente de bind mount en Docker) se reporte como `FAIL`.
3. `test_env_never_leaks_secret_values`: comprueba que el valor de `DB_PASSWORD` no aparezca ni en la salida legible ni en el JSON.
4. `test_env_placeholder_values_trigger_warn`: valida que los placeholders `tu_usuario_aqui` y `tu_password_aqui` emitan `WARN` indicando únicamente los nombres de clave (`DB_PASSWORD`, `DB_USER`).
5. `test_pandas_v3_detected_as_fail`: simula `pandas 3.1.0` y verifica que sea marcado como `FAIL` por incompatibilidad con `wfdb==4.1.2`.
6. `test_docker_not_installed_vs_daemon_unreachable`: valida la distinción entre ausencia del binario `docker` (`FAIL`) y daemon inaccesible (`WARN`).
7. `test_services_separate_tcp_open_from_app_health`: valida que Kafka con puerto abierto reporte `app_check="not_checked"`, MLflow con puerto abierto y HTTP `403` reporte `FAIL`, FastAPI con HTTP `200` reporte `OK` y Grafana cerrado reporte `WARN`.
8. `test_json_and_human_outputs_are_consistent_and_cwd_independent`: ejecuta `doctor.main()` cambiando el directorio actual (`os.chdir`) a otra carpeta, validando coincidencia de `exit_code=1` y contadores entre salida legible y `--json`.

### Hallazgo real durante la ejecución de pruebas
- En la primera corrida dentro de `lambda-architecture-python-env`, `test_services_separate_tcp_open_from_app_health` **falló** (`AssertionError: 'OK' != 'FAIL'` en `service.mlflow`), porque el contenedor tenía definida `MLFLOW_URI=http://mlflow:5000` en `os.environ` y el doble HTTP del test filtraba por `"5001"`.
- **Corrección:** Se aisló `os.environ` en la prueba mediante `mock.patch.dict(os.environ, {}, clear=True)` y se volvió a ejecutar la suite en ambos entornos.

### Resultados observados

| Entorno | Comando ejecutado | Resultado esperado | Resultado observado |
|---|---|---|---|
| Anfitrión (Python `3.10.12`) | `python3 -m unittest discover -s tests -v` | 8 pruebas en `OK`, código `0` | **Ran 8 tests in 2.826s — OK** (código `0`) |
| Contenedor (`lambda-architecture-python-env`, Python `3.12.16`) | `docker exec lambda-architecture-python-env python -m unittest discover -s tests -v` | 8 pruebas en `OK`, código `0` | **Ran 8 tests in 0.065s — OK** (código `0`) |

---

## 2. Ejecución real de `tools/doctor.py`

| # | Entorno y directorio | Comando ejecutado | Resultado esperado | Resultado observado |
|---|---|---|---|---|
| **1** | Anfitrión (raíz del repo, sin servicios) | `python3 tools/doctor.py --skip-services` | `WARN` por Python `3.10.12` y placeholders en `.env`; `FAIL` por módulos no instalados en el Python del sistema; `SKIP` en servicios; salida `1`. | `OK=11 \| WARN=3 \| FAIL=7 \| SKIP=1`, código `1`. Detectó correctamente que el daemon de Docker no era accesible dentro del sandbox (`WARN`) y que `docker` sí estaba instalado (`OK`). |
| **2** | Anfitrión (raíz del repo, validación JSON) | `python3 tools/doctor.py --json --skip-services \| python3 -c "import json, sys; ..."` | JSON válido con contadores idénticos a la salida legible. | `JSON_VALID {'OK': 11, 'WARN': 3, 'FAIL': 7, 'SKIP': 1} exit_code= 1`. |
| **3** | Anfitrión (raíz del repo, con acceso a Docker y red local) | `python3 tools/doctor.py` | Docker CLI + daemon `OK`; Kafka `9092` y Postgres `5432` TCP `OK` con `app_check=not_checked`; MLflow `5001` y Grafana `3000` HTTP `200`; detección real del estado de FastAPI `:8000`. | `OK=16 \| WARN=2 \| FAIL=8 \| SKIP=0`, código `1`. **Observación destacada:** `localhost:8000` tenía el puerto TCP abierto por el mapeo de Docker (`8000:8000`), pero `doctor.py` marcó `FAIL` porque `GET http://localhost:8000/` devolvió `[Errno 104] Connection reset by peer` al no estar corriendo `serving/query_api.py`. |
| **4** | Contenedor `lambda-architecture-python-env` (`/app`) | `docker exec lambda-architecture-python-env python tools/doctor.py` | Python `3.12.16` `OK`, los 10 módulos `OK` (incluyendo `pandas v2.3.3`, `kafka-python-ng v2.2.2`, `wfdb v4.1.2`, `mlflow v3.18.0`), Docker `SKIP`, Kafka/Postgres TCP `OK`, MLflow/Grafana HTTP `200`, FastAPI `WARN` (detenido), código `0`. | `OK=22 \| WARN=2 \| FAIL=0 \| SKIP=1`, código `0`. |
| **5** | Contenedor `lambda-architecture-python-env` desde `/tmp` (independencia de CWD + JSON) | `docker exec -w /tmp lambda-architecture-python-env python /app/tools/doctor.py --json` | Resuelve `project_root=/app` pese a ejecutarse desde `/tmp`, JSON válido con `OK=22, WARN=2, FAIL=0, SKIP=1`, código `0`. | `DOCKER_JSON_OK /app {'OK': 22, 'WARN': 2, 'FAIL': 0, 'SKIP': 1} exit_code= 0`. |

---

## 3. Límites declarados y pruebas NO ejecutadas

- **Compatibilidad de SO no probada:** Las ejecuciones reales se realizaron únicamente en **Linux Mint 21 (`x86_64`)** y en el contenedor **Linux `python:3.12`**. No se ejecutó en Windows ni en macOS; por tanto, no se afirma compatibilidad probada en esos sistemas.
- **Límite de protocolos de red:** En Kafka (`kafka:29092` / `localhost:9092`) y PostgreSQL (`postgres:5432` / `localhost:5432`) solo se comprobó apertura de socket TCP; no se verificaron tópicos existentes, offsets, credenciales SQL ni existencia de tablas (`cardiac_anomalies`, `vitals_daily_batch`).
- **Límite funcional:** `tools/doctor.py` no ejecuta el pipeline de extremo a extremo ni verifica la inferencia de `model_ecg`. La prueba con `serving/query_api.py` activo en ejecución no se repitió en esta sesión (solo se validó mediante doble de prueba HTTP `200` en `unittest` y mediante fallo real `Connection reset by peer` cuando estaba detenido).
