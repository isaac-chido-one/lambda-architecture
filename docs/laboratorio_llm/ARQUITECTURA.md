# Arquitectura Final del Sistema Medical IoT (Lambda Architecture)

- **Repositorio y ruta:** `https://github.com/jrruiz68/lambda-architecture.git` · `/home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture`
- **Rama y commit final evaluado:** `master` · `6bebc9e` *(commit inicial de referencia: `a2ca335`; fusión de ajustes de portabilidad/contenerización: `1aeb489`; incorporación del diagnóstico ejecutable `tools/doctor.py` y `tests/test_doctor.py`: `6bebc9e`)*
- **Entorno verificado:** Linux Mint 21 (`Linux 5.15.0-204-generic x86_64`), Docker `29.10.1`, Docker Compose `v2.10.2`, Python `3.10.12` (anfitrión) y Python `3.12.16` (`/app/venv/bin/python` dentro de `lambda-architecture-python-env`).

---

## 1. Vista Estática (Componentes, Responsabilidades y Relaciones)

La vista estática representa los módulos reales presentes en la versión final (`6bebc9e`), los almacenes de datos/modelos, la herramienta auxiliar de diagnóstico y sus pruebas automatizadas. Las capas centrales de la Arquitectura Lambda (**Ingesta**, **Speed Layer**, **Batch Layer** y **Serving Layer**) conservan intactas sus responsabilidades y contratos.

```mermaid
flowchart LR
  subgraph Dataset["Fuente Clínica y Configuración"]
    MIT["MIT-BIH Dataset<br/>data/raw/100 (.dat, .hea)"]
    CFG["Configuración Local<br/>.env, docker-compose.yml,<br/>requirements.txt"]
  end

  subgraph Ingestion["Fuente de Datos y Mensajería"]
    SIM["Simulador de Sensor<br/>data_sources/sensor_simulador.py<br/>run_sensor()"]
    INIT["Inicializador de Tópicos<br/>docker-compose.yml (init-kafka)"]
    KAFKA[("Apache Kafka<br/>Tópico: ecg_raw")]
  end

  subgraph SpeedLayer["Speed Layer (Tiempo Real)"]
    DET["Detector de Anomalías<br/>streaming/anomaly_detector.py<br/>run_anomaly_detector()"]
  end

  subgraph BatchLayer["Batch Layer (Histórico y ML)"]
    DL_ING["Ingestor Data Lake<br/>streaming/raw_to_datalake.py<br/>run_datalake_ingestion()"]
    DL_FS[("Master Dataset (Data Lake)<br/>data/datalake/YYYY-MM-DD/raw_ecg.jsonl")]
    SCHED["Orquestador Batch<br/>batch/scheduler.py<br/>iniciar_scheduler()"]
    BPROC["Procesador Diario Batch<br/>batch/batch_daily_processor.py<br/>run_batch_processor()"]
    TRAIN["Entrenador de Modelo<br/>batch/train_model.py<br/>train()"]
    MLFLOW[("MLflow Tracking & Registry<br/>batch/mlflow.db + batch/mlruns<br/>Modelo: model_ecg")]
  end

  subgraph ServingLayer["Serving Layer y Visualización"]
    PG[("PostgreSQL (medical_iot)<br/>Tablas: cardiac_anomalies,<br/>vitals_daily_batch")]
    API["Query API (FastAPI)<br/>serving/query_api.py<br/>/realtime, /batch, /summary, /unified/{patient_id}"]
    GRAF["Grafana Dashboard<br/>Medical_IOT (Puerto 3000)"]
  end

  subgraph Control["Orquestación Auxiliar, Diagnóstico y Pruebas"]
    GUI["Command Center GUI<br/>main_launcher.py"]
    CLEAN["Reset de Entorno<br/>clean_project.py"]
    DOC["Diagnóstico de Solo Lectura<br/>tools/doctor.py (stdlib)"]
    TEST["Pruebas Unitarias<br/>tests/test_doctor.py (unittest)"]
  end

  MIT -->|"wfdb.rdrecord('data/raw/100')"| SIM
  MIT -->|"wfdb.rdrecord('data/raw/100')"| TRAIN
  INIT -->|"kafka-topics --create (ecg_raw, vital_signs)"| KAFKA
  SIM -->|"KafkaProducer.send('ecg_raw', JSON)"| KAFKA
  KAFKA -->|"KafkaConsumer (offset=latest)"| DET
  KAFKA -->|"KafkaConsumer (offset=earliest, group=datalake-group)"| DL_ING
  DL_ING -->|"Append JSONL por fecha"| DL_FS
  SCHED -->|"subprocess.run() cada 60s"| BPROC
  DL_FS -->|"Lectura JSONL del día"| BPROC
  TRAIN -->|"mlflow.sklearn.log_model('model_ecg', cloudpickle)"| MLFLOW
  MLFLOW -->|"mlflow.sklearn.load_model('models:/model_ecg/v')"| DET
  DET -->|"INSERT INTO cardiac_anomalies"| PG
  BPROC -->|"INSERT ... ON CONFLICT DO UPDATE INTO vitals_daily_batch"| PG
  PG -->|"SELECT (psycopg2 RealDictCursor)"| API
  PG -->|"Consultas SQL Time Series y Table"| GRAF

  GUI -.->|"subprocess.Popen() / monitoreo TCP"| SIM
  GUI -.->|"subprocess.Popen()"| DET
  GUI -.->|"subprocess.Popen()"| DL_ING
  GUI -.->|"subprocess.Popen()"| SCHED
  GUI -.->|"subprocess.Popen()"| API

  DOC -.->|"Solo lectura (existencia/claves sin secretos)"| CFG
  DOC -.->|"Solo lectura (100.dat, 100.hea)"| MIT
  DOC -.->|"Sondeo TCP"| KAFKA
  DOC -.->|"Sondeo TCP"| PG
  DOC -.->|"TCP + HTTP GET /health"| MLFLOW
  DOC -.->|"TCP + HTTP GET /api/health"| GRAF
  DOC -.->|"TCP + HTTP GET /"| API
  TEST -.->|"unittest + tempfile / mocks"| DOC
```

### Tabla de Componentes y Contratos (Evidencia en Código)

| Componente | Responsabilidad | Archivo y Función Clave | Entrada (Contrato) | Salida (Contrato) |
|---|---|---|---|---|
| **Simulador de Sensor** | Lee la señal clínica MIT-BIH (canal 0) y transmite muestras continuas cada `0.01s`. | `data_sources/sensor_simulador.py` (`run_sensor`) | Archivos `data/raw/100.dat` y `100.hea` vía `wfdb.rdrecord`. | Mensaje JSON en tópico Kafka `ecg_raw`: `{"patient_id": str, "ecg_value": float, "timestamp": ISO8601}`. |
| **Ingestor Data Lake** | Consume el stream desde Kafka con política `earliest` y persiste el Master Dataset inmutable particionado por día. | `streaming/raw_to_datalake.py` (`run_datalake_ingestion`) | Mensajes JSON del tópico `ecg_raw` (`group_id='datalake-group'`). | Archivo `data/datalake/YYYY-MM-DD/raw_ecg.jsonl` (escritura *append-only*). |
| **Entrenador de Modelo** | Segmenta `650,000` puntos en `6,500` ventanas de `100` muestras, entrena `IsolationForest(contamination=0.01)` y lo registra en MLflow con `serialization_format="cloudpickle"`. | `batch/train_model.py` (`train`) | Señal `data/raw/100` (`WINDOW_SIZE = 100`). | Modelo registrado `model_ecg` en MLflow (`batch/mlflow.db` y `batch/mlruns`). |
| **Detector de Anomalías (Speed Layer)** | Mantiene una ventana deslizante (`deque(maxlen=100)`) por paciente, ejecuta inferencia con `model_ecg` y guarda cada muestra evaluada. | `streaming/anomaly_detector.py` (`run_anomaly_detector`, `DatabaseManager`) | Mensajes JSON de `ecg_raw` (`auto_offset_reset='latest'`) + modelo `models:/model_ecg/<v>` de MLflow. | `INSERT INTO cardiac_anomalies (patient_id, timestamp, ecg_value, is_anomaly)` en PostgreSQL. |
| **Procesador Diario (Batch Layer)** | Lee todas las muestras del día en el Data Lake, agrupa por `patient_id` (`count`, `mean`, `max`, `min`) y actualiza la vista batch. | `batch/batch_daily_processor.py` (`run_batch_processor`) | `data/datalake/YYYY-MM-DD/raw_ecg.jsonl`. | `INSERT ... ON CONFLICT (fecha, patient_id) DO UPDATE` en tabla `vitals_daily_batch` de PostgreSQL. |
| **Orquestador Batch** | Ejecuta periódicamente `batch_daily_processor.py` cada 60 segundos como subproceso. | `batch/scheduler.py` (`iniciar_scheduler`, `ejecutar_batch_processor`) | Temporizador `INTERVALO_SEGUNDOS = 60`. | Invocación `subprocess.run([sys.executable, 'batch/batch_daily_processor.py'])`. |
| **Query API (Serving Layer)** | Expone vistas en tiempo real, batch y unificada (*Lambda Merge*) mediante endpoints HTTP REST. | `serving/query_api.py` (`get_realtime_view`, `get_batch_view`, `get_summary`, `get_unified_view`) | Peticiones HTTP `GET /`, `/realtime`, `/batch`, `/summary`, `/unified/{patient_id}`. | Respuestas JSON combinando `vitals_daily_batch` y `cardiac_anomalies`. |
| **Diagnóstico Ejecutable** | Inspecciona en solo lectura SO/intérprete, archivos requeridos, módulos importables (`pip` → `import`), Docker/Compose y conectividad/salud de servicios sin exponer secretos. | `tools/doctor.py` (`build_report`, `check_environment`, `check_project_files`, `check_python_modules`, `check_docker`, `check_services`, `main`) | CLI (`--json`, `--root`, `--timeout`, `--require-services`, `--skip-services`), archivos locales y sockets/HTTP. | Reporte legible o JSON estructurado + código de salida (`0`, `1` o `2`). |
| **Pruebas Automatizadas** | Verifica con directorios temporales y dobles de prueba las detecciones de fallos, no fuga de secretos e independencia del directorio actual (`CWD`). | `tests/test_doctor.py` (`TestDoctorFilesAndSecrets`, `TestDoctorModulesDockerAndServices`, `TestDoctorCLIAndCWDIndependence`) | `python -m unittest discover -s tests -v`. | 8 casos de prueba deterministas sin modificar datos reales del repositorio. |
| **Utilidades de Control** | `main_launcher.py` ofrece una GUI Tkinter para lanzar procesos en el host; `clean_project.py` reinicia tablas, Data Lake, MLflow y tópicos. | `main_launcher.py` (`LambdaCommandCenter`), `clean_project.py` (`main`) | Interacción de usuario / CLI (`--yes`). | Gestión de subprocesos o limpieza controlada del entorno de datos. |

---

## 2. Vista Física (Entornos, Contenedores y Despliegue)

La vista física describe el despliegue real definido en `docker-compose.yml` en la versión final (`6bebc9e`). Respecto al commit original `a2ca335`, se incorporó el contenedor `python-env` (`lambda-architecture-python-env`, imagen `python:3.12`) con entorno virtual aislado, persistencia de Grafana en `./data/grafana`, auto-creación de `.env` y `batch/mlflow.db` (`chmod 666`), compatibilidad con MLflow `3.18.0`, zona horaria `America/Mexico_City` y política `restart: unless-stopped` en ZooKeeper y Kafka. `tools/doctor.py` y `tests/test_doctor.py` no añaden contenedores ni puertos: se ejecutan tanto en el anfitrión como dentro de `lambda-architecture-python-env`.

```mermaid
flowchart TB
  subgraph Host["Nodo Anfitrión (Linux Mint 21 · x86_64 · Docker 29.10.1 / Compose v2.10.2)"]
    FS_CODE["Código Fuente y Configuración<br/>./ (montado en /app)"]
    FS_RAW["Dataset Clínico MIT-BIH<br/>./data/raw/100.*"]
    FS_DL["Data Lake Local<br/>./data/datalake/YYYY-MM-DD/raw_ecg.jsonl"]
    FS_PG["Volumen PostgreSQL<br/>./data/postgres"]
    FS_GF["Volumen Grafana<br/>./data/grafana"]
    FS_ML["Volumen MLflow<br/>./batch/mlflow.db y ./batch/mlruns"]
    HOST_CLI["Terminal Anfitrión (Python 3.10.12)<br/>tools/doctor.py, tests/test_doctor.py,<br/>main_launcher.py (GUI)"]
    BROWSER["Cliente / Navegador Web<br/>localhost:3000, :5001, :8000"]

    subgraph DockerNet["Red Docker Compose (lambda-architecture_default)"]
      ZK["Contenedor: zookeeper<br/>confluentinc/cp-zookeeper:7.4.0<br/>Puerto interno: 2181 · restart: unless-stopped"]
      KF["Contenedor: kafka<br/>confluentinc/cp-kafka:7.4.0<br/>Interno: kafka:29092 | Host: 9092 · restart: unless-stopped"]
      INITK["Contenedor efímero: init-kafka<br/>confluentinc/cp-kafka:7.4.0<br/>Crea tópicos ecg_raw y vital_signs"]
      PGC["Contenedor: postgres<br/>postgres:15 (DB: medical_iot)<br/>Interno: postgres:5432 | Host: 5432"]
      MLC["Contenedor: mlflow<br/>ghcr.io/mlflow/mlflow:latest (v3.18.0)<br/>Interno: mlflow:5000 | Host: 5001"]
      GFC["Contenedor: grafana<br/>grafana/grafana:10.0.0 (user: 0)<br/>Interno: 3000 | Host: 3000"]

      subgraph PyEnv["Contenedor: python-env (lambda-architecture-python-env · python:3.12.16)"]
        VENV["Entorno Virtual: /app/venv<br/>TZ=America/Mexico_City<br/>pandas 2.3.3 · wfdb 4.1.2 · mlflow 3.18.0"]
        P_TRAIN["Proceso: batch/train_model.py"]
        P_SIM["Proceso: data_sources/sensor_simulador.py"]
        P_DL["Proceso: streaming/raw_to_datalake.py"]
        P_DET["Proceso: streaming/anomaly_detector.py"]
        P_SCH["Proceso: batch/scheduler.py -> batch_daily_processor.py"]
        P_API["Proceso: serving/query_api.py (Uvicorn :8000)"]
        P_DOC["Diagnóstico/Tests: tools/doctor.py · tests/test_doctor.py"]
      end
    end
  end

  ZK <-->|"TCP 2181"| KF
  INITK -->|"TCP kafka:29092"| KF
  P_SIM -->|"TCP kafka:29092"| KF
  KF -->|"TCP kafka:29092"| P_DL
  KF -->|"TCP kafka:29092"| P_DET
  P_TRAIN -->|"HTTP mlflow:5000"| MLC
  MLC -->|"HTTP mlflow:5000 + /mlruns"| P_DET
  P_DET -->|"TCP postgres:5432"| PGC
  P_SCH -->|"TCP postgres:5432"| PGC
  PGC -->|"TCP postgres:5432"| P_API
  PGC -->|"TCP postgres:5432"| GFC

  P_DOC -.->|"TCP / HTTP en red Docker"| DockerNet
  HOST_CLI -.->|"Docker socket + TCP/HTTP localhost"| DockerNet

  FS_CODE <-->|"Bind mount .:/app"| PyEnv
  FS_RAW -->|"Lectura vía /app/data/raw"| PyEnv
  P_DL -->|"Escritura vía /app/data/datalake"| FS_DL
  FS_DL -->|"Lectura vía /app/data/datalake"| P_SCH
  FS_ML <-->|"Bind mount ./batch y ./batch/mlruns"| MLC
  FS_ML <-->|"Bind mount ./batch/mlruns:/mlruns"| PyEnv
  FS_PG <-->|"Bind mount /var/lib/postgresql/data"| PGC
  FS_GF <-->|"Bind mount /var/lib/grafana"| GFC

  BROWSER -->|"HTTP localhost:3000"| GFC
  BROWSER -->|"HTTP localhost:5001"| MLC
  BROWSER -->|"HTTP localhost:8000"| P_API
```

### Evidencia de Despliegue y Ubicación de Ejecución

| Nodo / Contenedor | Imagen / Entorno | Puertos (Host → Contenedor) | Volúmenes Montados | Procesos y Configuración Clave |
|---|---|---|---|---|
| `zookeeper` | `confluentinc/cp-zookeeper:7.4.0` | `2181/tcp` (red interna) | Ninguno (efímero) | Coordinación de broker Kafka (`restart: unless-stopped`). |
| `kafka` | `confluentinc/cp-kafka:7.4.0` | `9092:9092` (host) y `29092` (interna `PLAINTEXT`) | Ninguno | Broker Kafka ID `1` (`restart: unless-stopped`). |
| `init-kafka` | `confluentinc/cp-kafka:7.4.0` | Sin puertos expuestos | Ninguno | Espera 10s, crea `vital_signs` y `ecg_raw`, y finaliza (`Exited (0)`). |
| `postgres` | `postgres:15` | `5432:5432` | `./data/postgres:/var/lib/postgresql/data` | Motor PostgreSQL 15 con base de datos `medical_iot`. |
| `mlflow` | `ghcr.io/mlflow/mlflow:latest` (`3.18.0`) | `5001:5000` | `./batch/mlruns:/mlruns`, `./batch:/batch` | Inicializa `/batch/mlflow.db` (`chmod 666`) y levanta servidor con `--allowed-hosts '*'` y `MLFLOW_SERVER_DISABLE_SECURITY_MIDDLEWARE=true`. |
| `grafana` | `grafana/grafana:10.0.0` (`user: "0"`) | `3000:3000` | `./data/grafana:/var/lib/grafana` | Persistencia de Data Source PostgreSQL (`postgres:5432`) y dashboard `Medical_IOT` (`data/grafana/` excluido en `.gitignore`). |
| `python-env` (`lambda-architecture-python-env`) | `python:3.12` (`3.12.16` en `/app/venv`) | `8000:8000` | `.:/app`, `./batch/mlruns:/mlruns` | Auto-crea `.env` desde `.env.example` y `batch/mlflow.db` (`chmod 666`), instala `requirements.txt` (`pandas 2.3.3`), define `TZ=America/Mexico_City` y `MLFLOW_ALLOW_MODEL_CODE_EXECUTION=true`, y ejecuta los scripts del pipeline y `tools/doctor.py`. |
| **Anfitrión Linux** | Linux Mint 21 (`Python 3.10.12`) | Acceso a `localhost:9092, 5432, 5001, 3000, 8000` | Workspace local `./` | Ejecuta `docker compose`, `python3 tools/doctor.py` (incluye auditoría del daemon Docker), `python3 -m unittest` y, opcionalmente, `main_launcher.py` (Tkinter). |

> **Límites físicos confirmados:**
> - `main_launcher.py` requiere entorno gráfico (`tkinter`) y verifica puertos en `localhost`, por lo que pertenece al anfitrión y no al contenedor headless `lambda-architecture-python-env`.
> - El despliegue y las pruebas fueron verificados en **Linux Mint 21 (`x86_64`)** y en el contenedor **Linux `python:3.12`**; no se ejecutaron en Windows ni macOS.

---

## 3. Vista Dinámica (Escenarios Comprobados)

### Escenario A · Recorrido principal del pipeline Lambda (de la muestra ECG a la consulta unificada)

- **Escenario:** Ingesta de telemetría ECG de `PACIENTE-100`, bifurcación en Kafka hacia **Speed Layer** (ventana deslizante de 100 muestras + `IsolationForest`) y **Batch Layer** (Data Lake inmutable + agregación periódica cada 60s), y consulta consolidada (*Lambda Merge*) en `GET /unified/PACIENTE-100` y Grafana.
- **Precondición:** `batch/train_model.py` ya registró `model_ecg` v1 en MLflow (`serialization_format="cloudpickle"`).

```mermaid
sequenceDiagram
  autonumber
  participant MIT as "Dataset MIT-BIH<br/>(data/raw/100)"
  participant SIM as "Sensor Simulador<br/>(sensor_simulador.py)"
  participant KF as "Apache Kafka<br/>(Tópico: ecg_raw)"
  participant DL as "Ingestor Data Lake<br/>(raw_to_datalake.py)"
  participant FS as "Data Lake JSONL<br/>(data/datalake/YYYY-MM-DD/)"
  participant DET as "Detector Anomalías<br/>(anomaly_detector.py)"
  participant ML as "MLflow Server<br/>(model_ecg)"
  participant SCH as "Scheduler & Batch<br/>(scheduler.py / batch_daily_processor.py)"
  participant PG as "PostgreSQL<br/>(medical_iot)"
  participant API as "Query API FastAPI<br/>(serving/query_api.py)"
  participant CLI as "Cliente HTTP / Grafana"

  Note over DET,PG: Arranque de Speed Layer
  DET->>ML: load_latest_model() -> GET models:/model_ecg/1
  ML-->>DET: Modelo IsolationForest (window_size=100)
  DET->>PG: CREATE TABLE IF NOT EXISTS cardiac_anomalies

  Note over MIT,KF: Generación continua de stream (100 Hz)
  MIT->>SIM: wfdb.rdrecord('data/raw/100') carga 650,000 muestras
  loop Cada 0.01 segundos por muestra
    SIM->>KF: producer.send('ecg_raw', {patient_id: 'PACIENTE-100', ecg_value, timestamp})
  end

  par Bifurcación Lambda: Ruta Batch (Master Dataset)
    KF->>DL: Consume mensaje (auto_offset_reset='earliest', group='datalake-group')
    DL->>FS: Append línea JSON en data/datalake/YYYY-MM-DD/raw_ecg.jsonl
  and Bifurcación Lambda: Ruta Speed (Tiempo Real)
    KF->>DET: Consume mensaje (auto_offset_reset='latest')
    DET->>DET: Agrega ecg_value a patient_buffers['PACIENTE-100'] (deque maxlen=100)
    alt len(buffer) == 100
      DET->>DET: model.predict(input_data.reshape(1, 100)) -> -1 (anomalía) o 1 (normal)
      DET->>PG: INSERT INTO cardiac_anomalies (patient_id, timestamp, ecg_value, is_anomaly)
    end
  end

  Note over SCH,PG: Consolidación periódica Batch Layer (cada 60s)
  loop Cada 60 segundos (INTERVALO_SEGUNDOS)
    SCH->>FS: Lee todas las líneas de data/datalake/YYYY-MM-DD/raw_ecg.jsonl
    SCH->>SCH: DataFrame.groupby('patient_id').agg(count, mean, max, min)
    SCH->>PG: CREATE TABLE IF NOT EXISTS vitals_daily_batch
    SCH->>PG: INSERT INTO vitals_daily_batch ... ON CONFLICT (fecha, patient_id) DO UPDATE
  end

  Note over CLI,PG: Consulta Unificada (Serving Layer & Visualización)
  CLI->>API: GET /unified/PACIENTE-100
  API->>PG: SELECT fecha, total_muestras, promedio_ecg, max_ecg, min_ecg FROM vitals_daily_batch LIMIT 7
  PG-->>API: historical_trend_batch
  API->>PG: SELECT timestamp, ecg_value FROM cardiac_anomalies WHERE is_anomaly=true AND DATE(timestamp)=today LIMIT 20
  PG-->>API: critical_alerts_today_speed
  API-->>CLI: JSON Merge {historical_trend_batch, critical_alerts_today_speed}
```

### Escenario B · Diagnóstico ejecutable previo al arranque (`tools/doctor.py`)

- **Escenario:** Un integrante ejecuta `tools/doctor.py` (en el anfitrión o dentro de `lambda-architecture-python-env`, incluso desde otro directorio como `/tmp`) para verificar prerrequisitos y distinguir entre puertos TCP abiertos y servicios HTTP realmente saludables antes de operar el pipeline.

```mermaid
sequenceDiagram
  autonumber
  participant USR as "Usuario / Terminal"
  participant DOC as "tools/doctor.py<br/>(main -> build_report)"
  participant FS as "Sistema de Archivos<br/>(project_root)"
  participant PY as "Intérprete Python<br/>(importlib)"
  participant DKR as "Docker CLI / Daemon"
  participant NET as "Servicios TCP/HTTP<br/>(Kafka, PG, MLflow, Grafana, API)"

  USR->>DOC: python tools/doctor.py [--json] [--root ...] [--timeout 2.0]
  DOC->>DOC: Resuelve project_root desde __file__ (independiente de CWD)
  DOC->>FS: Verifica docker-compose.yml, requirements.txt, 100.dat/hea, batch/mlflow.db y claves de .env (sin secretos)
  FS-->>DOC: Existencia, tamaños, tipo archivo/dir y endpoints no secretos
  DOC->>PY: Verifica versión 3.12, find_spec() de 10 módulos y pandas < 3.0
  PY-->>DOC: Estados OK / WARN / FAIL y versiones instaladas
  alt En anfitrión (docker en PATH)
    DOC->>DKR: docker --version, docker compose version, docker info (timeout acotado)
    DKR-->>DOC: CLI disponible y estado real del daemon
  else En contenedor (/.dockerenv sin docker)
    DOC->>DOC: Registra docker.cli como SKIP con acción sugerida
  end
  par Sondeo de servicios con timeout acotado
    DOC->>NET: Socket TCP a Kafka y PostgreSQL
    NET-->>DOC: tcp_reachable (app_check='not_checked' explícito)
  and Sondeo TCP + HTTP de aplicación
    DOC->>NET: TCP + GET MLflow (/health), Grafana (/api/health), FastAPI (/)
    NET-->>DOC: tcp_reachable + código HTTP (detecta puerto abierto con fallo HTTP como FAIL)
  end
  DOC-->>USR: Imprime reporte texto o JSON + límites explícitos y código de salida (0 o 1)
```

### Evidencia Observada en el Entorno Final

1. **Entrenamiento y persistencia Lambda (Escenario A):**
   - `batch/train_model.py` cargó `650,000` puntos de `data/raw/100`, entrenó `6,500` ventanas y registró `model_ecg` v1 en MLflow (`run_id: f6a94585439a4c0382511dd11d2290a9`).
   - En PostgreSQL (`medical_iot`) se comprobaron registros poblados tanto en `cardiac_anomalies` (Speed Layer) como en `vitals_daily_batch` (Batch Layer, `PACIENTE-100`).
   - El dashboard `Medical_IOT` en Grafana quedó guardado de forma persistente en `./data/grafana`.
2. **Diagnóstico ejecutable y pruebas automatizadas (Escenario B):**
   - **Pruebas unitarias (`tests/test_doctor.py`):** 8/8 `OK` tanto en anfitrión (`Python 3.10.12`) como en `lambda-architecture-python-env` (`Python 3.12.16`).
   - **Ejecución dentro del contenedor desde `/tmp` (`--json`):** `project_root=/app`, `OK=22 | WARN=2 | FAIL=0 | SKIP=1`, código de salida `0`.
   - **Ejecución desde el anfitrión (`python3 tools/doctor.py`):** `Docker CLI + daemon OK`, `MLflow` y `Grafana` `HTTP 200`, `Kafka` y `PostgreSQL` TCP `OK` (`app_check="not_checked"`), y comprobación real en vivo de que `localhost:8000` tenía el puerto TCP abierto por Docker pero falló al nivel HTTP (`[Errno 104] Connection reset by peer` → `FAIL`) al estar detenido `serving/query_api.py`.
3. **Observaciones abiertas del código base:**
   - Si `batch/scheduler.py` se detiene, la Speed Layer sigue escribiendo en `cardiac_anomalies` y `/unified/{patient_id}` (`serving/query_api.py`) continúa entregando las alertas del día con el último resumen disponible en `vitals_daily_batch`.
   - El tópico `vital_signs` se crea en `init-kafka` (`docker-compose.yml`), pero ningún script Python actual publica ni consume de él; todo el flujo activo usa `ecg_raw`.

---

## 4. Resumen de Evolución Respecto a la Versión Inicial (`a2ca335`)

| Vista | Versión inicial (`a2ca335`) | Versión final (`6bebc9e`) | Preservación arquitectónica |
|---|---|---|---|
| **Estática** | Módulos del pipeline Lambda (`data_sources/`, `streaming/`, `batch/`, `serving/`), `main_launcher.py` y `clean_project.py`. | Añade `tools/doctor.py` (diagnóstico de solo lectura) y `tests/test_doctor.py` (8 pruebas unitarias); fija `pandas>=2.0.0,<3.0.0` y `serialization_format="cloudpickle"`. | **Preservada:** ningún contrato de Ingesta, Speed, Batch ni Serving fue alterado. |
| **Física** | 6 servicios Docker (`zookeeper`, `kafka`, `init-kafka`, `postgres`, `grafana` sin volumen persistente, `mlflow` con bind mount directo al archivo `mlflow.db`) + Python 3.12 manual en host. | Añade contenedor `python-env` (`lambda-architecture-python-env`, Python `3.12.16`, `TZ=America/Mexico_City`), persistencia de Grafana (`./data/grafana`), montaje `./batch:/batch` con auto-creación de `.env` y `batch/mlflow.db` (`chmod 666`), y `restart: unless-stopped` en ZooKeeper/Kafka. | **Preservada y mejorada:** misma topología lógica de servicios, mayor portabilidad y reproducibilidad. |
| **Dinámica** | Flujo Lambda de ingesta → bifurcación Kafka → Speed/Batch → Serving/Grafana. | Conserva idéntico el flujo principal Lambda (Escenario A) e incorpora el flujo auxiliar bajo demanda de diagnóstico previo `tools/doctor.py` (Escenario B). | **Preservada:** el flujo de telemetría e inferencia no cambia. |
