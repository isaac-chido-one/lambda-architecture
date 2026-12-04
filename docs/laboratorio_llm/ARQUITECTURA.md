# Arquitectura Actual del Sistema Medical IoT (Lambda Architecture)

- **Repositorio y ruta:** `/home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture`
- **Rama y commit base evaluado:** `isaac-r-improvement` (`a2ca335`)
- **Cambios locales presentes en el entorno:** ajustes de portabilidad/contenerización en `docker-compose.yml` (servicio `python-env` con Python 3.12, persistencia de Grafana, auto-inicialización de `.env` y `batch/mlflow.db`, banderas de seguridad de MLflow 3.x), `batch/train_model.py` (`serialization_format="cloudpickle"`), `requirements.txt` (`pandas>=2.0.0,<3.0.0`) y `.gitignore` (`data/grafana/`).

---

## 1. Vista Estática (Componentes, Responsabilidades y Relaciones)

La vista estática muestra los módulos de software reales en el repositorio, los almacenes de datos/modelos y las interfaces o contratos con los que se comunican.

```mermaid
flowchart LR
  subgraph Dataset["Fuente Clínica (Archivos)"]
    MIT["MIT-BIH Dataset<br/>data/raw/100 (.dat, .hea)"]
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

  subgraph Control["Orquestación Auxiliar y Diagnóstico"]
    GUI["Command Center GUI<br/>main_launcher.py"]
    CLEAN["Reset de Entorno<br/>clean_project.py"]
    DOC["Diagnóstico de Solo Lectura<br/>tools/doctor.py (stdlib)"]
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
  TRAIN -->|"mlflow.sklearn.log_model('model_ecg')"| MLFLOW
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
```

### Tabla de Componentes y Contratos (Evidencia en Código)

| Componente | Responsabilidad | Archivo y Función Clave | Entrada (Contrato) | Salida (Contrato) |
|---|---|---|---|---|
| **Simulador de Sensor** | Lee la señal clínica MIT-BIH (canal 0) y transmite muestras continuas cada `0.01s`. | `data_sources/sensor_simulador.py` (`run_sensor`) | Archivos `data/raw/100.dat` y `100.hea` vía `wfdb.rdrecord`. | Mensaje JSON en tópico Kafka `ecg_raw`: `{"patient_id": str, "ecg_value": float, "timestamp": ISO8601}`. |
| **Ingestor Data Lake** | Consume el stream desde Kafka con política `earliest` y persiste el Master Dataset inmutable particionado por día. | `streaming/raw_to_datalake.py` (`run_datalake_ingestion`) | Mensajes JSON del tópico `ecg_raw` (`group_id='datalake-group'`). | Archivo `data/datalake/YYYY-MM-DD/raw_ecg.jsonl` (escritura *append-only*). |
| **Entrenador de Modelo** | Segmenta `650,000` puntos en `6,500` ventanas de `100` muestras, entrena `IsolationForest(contamination=0.01)` y lo registra en MLflow. | `batch/train_model.py` (`train`) | Señal `data/raw/100` (`WINDOW_SIZE = 100`). | Modelo registrado `model_ecg` en MLflow (`batch/mlflow.db` y `batch/mlruns`). |
| **Detector de Anomalías (Speed Layer)** | Mantiene una ventana deslizante (`deque(maxlen=100)`) por paciente, ejecuta inferencia con `model_ecg` y guarda cada muestra evaluada. | `streaming/anomaly_detector.py` (`run_anomaly_detector`, `DatabaseManager`) | Mensajes JSON de `ecg_raw` (`auto_offset_reset='latest'`) + modelo `models:/model_ecg/<v>` de MLflow. | `INSERT INTO cardiac_anomalies (patient_id, timestamp, ecg_value, is_anomaly)` en PostgreSQL. |
| **Procesador Diario (Batch Layer)** | Lee todas las muestras del día en el Data Lake, agrupa por `patient_id` (`count`, `mean`, `max`, `min`) y actualiza la vista batch. | `batch/batch_daily_processor.py` (`run_batch_processor`) | `data/datalake/YYYY-MM-DD/raw_ecg.jsonl`. | `INSERT ... ON CONFLICT (fecha, patient_id) DO UPDATE` en tabla `vitals_daily_batch` de PostgreSQL. |
| **Orquestador Batch** | Ejecuta periódicamente `batch_daily_processor.py` cada 60 segundos como subproceso. | `batch/scheduler.py` (`iniciar_scheduler`, `ejecutar_batch_processor`) | Temporizador `INTERVALO_SEGUNDOS = 60`. | Invocación `subprocess.run([sys.executable, 'batch/batch_daily_processor.py'])`. |
| **Query API (Serving Layer)** | Expone vistas en tiempo real, batch y unificada (*Lambda Merge*) mediante endpoints HTTP REST. | `serving/query_api.py` (`get_realtime_view`, `get_batch_view`, `get_summary`, `get_unified_view`) | Peticiones HTTP `GET /realtime`, `/batch`, `/summary`, `/unified/{patient_id}`. | Respuestas JSON combinando `vitals_daily_batch` y `cardiac_anomalies`. |
| **Utilidades de Control y Diagnóstico** | `main_launcher.py` ofrece una GUI Tkinter para lanzar procesos en el host; `clean_project.py` reinicia tablas, Data Lake, MLflow y tópicos; `tools/doctor.py` audita en solo lectura archivos, módulos, Docker y salud de servicios (con `--json`). | `main_launcher.py` (`LambdaCommandCenter`), `clean_project.py` (`main`), `tools/doctor.py` (`build_report`, `main`) | Interacción de usuario / CLI (`--yes`, `--json`, `--root`). | Gestión de subprocesos, limpieza de datos o reporte de diagnóstico en texto/JSON (`tests/test_doctor.py`). |

---

## 2. Vista Física (Entornos, Contenedores y Despliegue)

La vista física describe dónde se ejecuta cada proceso y dónde residen los datos en el entorno actual comprobado (Linux con Docker Compose).

> **Nota sobre la evolución del despliegue:** En el repositorio original los scripts de Python se ejecutaban directamente en el sistema anfitrión conectándose a `localhost` (`9092`, `5432`, `5001`). En la configuración actual de `docker-compose.yml`, además de los servicios de infraestructura, se incorporó el contenedor `python-env` (`lambda_python_env`, imagen `python:3.12`) que monta el repositorio en `/app`, crea `/app/venv` y ejecuta los procesos Python dentro de la red interna de Docker Compose.

```mermaid
flowchart TB
  subgraph Host["Nodo Anfitrión (Linux · Workspace del Proyecto)"]
    FS_CODE["Código Fuente y Configuración<br/>./ (montado en /app)"]
    FS_RAW["Dataset Clínico MIT-BIH<br/>./data/raw/100.*"]
    FS_DL["Data Lake Local<br/>./data/datalake/YYYY-MM-DD/raw_ecg.jsonl"]
    FS_PG["Volumen PostgreSQL<br/>./data/postgres"]
    FS_GF["Volumen Grafana<br/>./data/grafana"]
    FS_ML["Volumen MLflow<br/>./batch/mlflow.db y ./batch/mlruns"]
    BROWSER["Cliente / Navegador Web<br/>localhost:3000, :5001, :8000"]

    subgraph DockerNet["Red Docker Compose (lambda-architecture_default)"]
      ZK["Contenedor: zookeeper<br/>confluentinc/cp-zookeeper:7.4.0<br/>Puerto interno: 2181"]
      KF["Contenedor: kafka<br/>confluentinc/cp-kafka:7.4.0<br/>Interno: kafka:29092 | Host: 9092"]
      INITK["Contenedor efímero: init-kafka<br/>confluentinc/cp-kafka:7.4.0<br/>Crea tópicos ecg_raw y vital_signs"]
      PGC["Contenedor: postgres<br/>postgres:15 (DB: medical_iot)<br/>Interno: postgres:5432 | Host: 5432"]
      MLC["Contenedor: mlflow<br/>ghcr.io/mlflow/mlflow:latest (v3.18.0)<br/>Interno: mlflow:5000 | Host: 5001"]
      GFC["Contenedor: grafana<br/>grafana/grafana:10.0.0<br/>Interno: 3000 | Host: 3000"]

      subgraph PyEnv["Contenedor: python-env (lambda_python_env · python:3.12)"]
        VENV["Entorno Virtual: /app/venv<br/>TZ=America/Mexico_City"]
        P_TRAIN["Proceso: batch/train_model.py"]
        P_SIM["Proceso: data_sources/sensor_simulador.py"]
        P_DL["Proceso: streaming/raw_to_datalake.py"]
        P_DET["Proceso: streaming/anomaly_detector.py"]
        P_SCH["Proceso: batch/scheduler.py -> batch_daily_processor.py"]
        P_API["Proceso: serving/query_api.py (Uvicorn :8000)"]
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

| Nodo / Contenedor | Imagen / Entorno | Puertos (Host -> Contenedor) | Volúmenes Montados | Procesos que Ejecuta |
|---|---|---|---|---|
| `zookeeper` | `confluentinc/cp-zookeeper:7.4.0` | `2181/tcp` (solo red interna) | Ninguno (efímero) | Coordinación de broker Kafka (`restart: unless-stopped`). |
| `kafka` | `confluentinc/cp-kafka:7.4.0` | `9092:9092` (host) y `29092` (red interna `PLAINTEXT`) | Ninguno | Broker Kafka ID `1` (`restart: unless-stopped`). |
| `init-kafka` | `confluentinc/cp-kafka:7.4.0` | Sin puertos expuestos | Ninguno | Script de inicialización que espera 10s, crea los tópicos `vital_signs` y `ecg_raw` y termina (`Exited (0)`). |
| `postgres` | `postgres:15` | `5432:5432` | `./data/postgres:/var/lib/postgresql/data` | Motor PostgreSQL 15 con base de datos `medical_iot`. |
| `mlflow` | `ghcr.io/mlflow/mlflow:latest` (3.18.0) | `5001:5000` | `./batch/mlruns:/mlruns`, `./batch:/batch` | Servidor MLflow (`sqlite:////batch/mlflow.db`, `--default-artifact-root ./mlruns`, `--allowed-hosts '*'`). |
| `grafana` | `grafana/grafana:10.0.0` (`user: "0"`) | `3000:3000` | `./data/grafana:/var/lib/grafana` | Servidor Grafana con Data Source PostgreSQL (`postgres:5432`) y dashboard `Medical_IOT`. |
| `python-env` (`lambda_python_env`) | `python:3.12` (`/app/venv`) | `8000:8000` | `.:/app`, `./batch/mlruns:/mlruns` | Inicializa `.env`, `batch/mlflow.db` y `/app/venv`; aloja la ejecución de `train_model.py`, `query_api.py`, `sensor_simulador.py`, `raw_to_datalake.py`, `anomaly_detector.py` y `scheduler.py`. |

> **Limitación/Pendiente física:** `main_launcher.py` utiliza `tkinter` (interfaz gráfica X11/escritorio) y verifica puertos en `localhost` (`9092`, `5432`, `5001`, `8000`), por lo que está diseñado para ejecutarse en el sistema anfitrión con entorno gráfico, no dentro del contenedor headless `lambda_python_env`.

---

## 3. Vista Dinámica (Recorrido de un Escenario de Extremo a Extremo)

- **Escenario:** Ingesta de telemetría ECG del paciente `PACIENTE-100`, procesamiento paralelo en **Speed Layer** (inferencia con ventana deslizante de 100 muestras) y **Batch Layer** (consolidación periódica desde el Data Lake), y consulta unificada (*Lambda Merge*) en la **Serving Layer**.
- **Precondición:** `batch/train_model.py` ya fue ejecutado y registró la versión `1` del modelo `model_ecg` (`IsolationForest`) en MLflow.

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

### Evidencia Observada del Escenario en el Entorno

1. **Entrenamiento del modelo (`batch/train_model.py`):**
   - **Resultado observado:** Cargó `650,000` puntos de `data/raw/100`, entrenó con `6,500` ventanas de tamaño `100` y registró `model_ecg` versión `1` en MLflow (`run_id: f6a94585439a4c0382511dd11d2290a9`).
2. **Almacenamiento Speed Layer (`cardiac_anomalies`) y Batch Layer (`vitals_daily_batch`) en PostgreSQL:**
   - **Resultado observado en BD:** Se verificó la existencia y población de ambas tablas en PostgreSQL (`cardiac_anomalies` con registros de inferencia en tiempo real y `vitals_daily_batch` con agregaciones para `PACIENTE-100`: `total_muestras`, `promedio_ecg`, `max_ecg`, `min_ecg`).
3. **Comportamiento ante fallos o paradas parciales (verificado por inspección de código):**
   - Si `batch/scheduler.py` se detiene, la Speed Layer (`anomaly_detector.py`) sigue insertando alertas en `cardiac_anomalies` y el endpoint `/unified/{patient_id}` (`serving/query_api.py`, líneas 120–175) continúa respondiendo con las alertas del día actual y el último histórico disponible en `vitals_daily_batch` (o lista vacía en `/batch` si la tabla aún no existiera, gracias al bloque `try/except` en líneas 76–86).
   - Nota: el tópico `vital_signs` se crea en `init-kafka` (`docker-compose.yml`, línea 79), pero ningún módulo Python actual publica ni consume de `vital_signs`; todo el flujo activo usa `ecg_raw`.
