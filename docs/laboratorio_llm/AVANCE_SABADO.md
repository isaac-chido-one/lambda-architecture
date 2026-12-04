# Avance del sábado · propuesta de mejora y arquitectura inicial

> **Objetivo:** dejar listo un cambio pequeño y verificable para implementar la próxima semana. No se espera entregar aquí la mejora terminada. Llena los campos con datos del repositorio y marca como `PENDIENTE` lo que todavía no hayas podido confirmar.

## 1. Identificación y estado de partida

| Dato | Información |
|---|---|
| Nombre | `PENDIENTE` (confirmar nombre completo del estudiante) |
| Grupo/equipo | `PENDIENTE` (confirmar grupo/equipo) |
| Repositorio/ruta de trabajo | `https://github.com/jrruiz68/lambda-architecture.git` · `/home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture` |
| Rama y commit inicial | Rama: `isaac-r-improvement` · Commit base: `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` (`a2ca335`) |
| Sistema operativo y versión | Linux Mint 21 (Vanessa) · Kernel `5.15.0-204-generic` · Arquitectura `x86_64` · Docker `29.10.0` |
| Agente y forma de acceso | Antigravity IDE Agent (lectura/edición de archivos del workspace y ejecución en terminal Bash / Docker comprobadas) |
| Cambios locales previos a conservar | `docker-compose.yml`, `batch/train_model.py`, `requirements.txt`, `.gitignore` y `AGENTS.md` (contenerización de Python 3.12, compatibilidad con MLflow 3.18 y Pandas < 3.0, auto-inicialización de `.env` y `batch/mlflow.db`, resiliencia de Kafka y persistencia de Grafana) |

---

## 2. Arquitectura actual antes del cambio

Los diagramas representan la arquitectura del sistema en el commit base `a2ca335` junto con la relación hacia el despliegue actual en Docker.

### Vista estática · módulos, responsabilidades e interfaces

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
```

**Evidencia en archivos/funciones:**
- `data_sources/sensor_simulador.py` (`run_sensor`): lee `data/raw/100` con `wfdb.rdrecord` y publica eventos JSON `{"patient_id", "ecg_value", "timestamp"}` en el tópico `ecg_raw` de Kafka cada `0.01s`.
- `streaming/raw_to_datalake.py` (`run_datalake_ingestion`): consume `ecg_raw` con `auto_offset_reset='earliest'` y escribe en `data/datalake/YYYY-MM-DD/raw_ecg.jsonl`.
- `batch/train_model.py` (`train`): divide las 650,000 muestras en 6,500 ventanas de tamaño 100, entrena `IsolationForest(contamination=0.01)` y registra el modelo `model_ecg` en MLflow.
- `streaming/anomaly_detector.py` (`load_latest_model`, `DatabaseManager`, `run_anomaly_detector`): consume `ecg_raw` con `auto_offset_reset='latest'`, evalúa ventanas deslizantes de 100 muestras (`deque(maxlen=100)`) con `model_ecg` y guarda en la tabla `cardiac_anomalies`.
- `batch/scheduler.py` (`iniciar_scheduler`) y `batch/batch_daily_processor.py` (`run_batch_processor`): cada 60s agregan `raw_ecg.jsonl` por `patient_id` (`count`, `mean`, `max`, `min`) y hacen `UPSERT` en `vitals_daily_batch`.
- `serving/query_api.py` (`get_realtime_view`, `get_batch_view`, `get_summary`, `get_unified_view`): expone la Serving Layer en FastAPI (puerto `8000`).

**Pendientes:** Confirmar si el tópico `vital_signs` (creado en `init-kafka`) se utilizará en alguna extensión futura, ya que ningún script actual publica ni consume de él.

### Vista física · entornos y despliegue

```mermaid
flowchart TB
  subgraph Host["Nodo Anfitrión (Linux Mint 21 · x86_64)"]
    FS_CODE["Repositorio Local (./)<br/>Código, .env, requirements.txt"]
    FS_DATA["Almacenamiento Host<br/>./data/raw, ./data/datalake,<br/>./data/postgres, ./data/grafana,<br/>./batch/mlflow.db, ./batch/mlruns"]
    BROWSER["Navegador / Cliente HTTP<br/>localhost:3000, :5001, :8000"]

    subgraph DockerNet["Red Docker Compose (lambda-architecture_default)"]
      ZK["zookeeper<br/>confluentinc/cp-zookeeper:7.4.0 (:2181)"]
      KF["kafka<br/>confluentinc/cp-kafka:7.4.0<br/>(kafka:29092 / host:9092)"]
      INITK["init-kafka<br/>confluentinc/cp-kafka:7.4.0 (efímero)"]
      PGC["postgres<br/>postgres:15 (postgres:5432 / host:5432)"]
      MLC["mlflow<br/>ghcr.io/mlflow/mlflow:latest<br/>(mlflow:5000 / host:5001)"]
      GFC["grafana<br/>grafana/grafana:10.0.0 (host:3000)"]
      PYENV["python-env (lambda-architecture-python-env)<br/>python:3.12 (/app/venv)<br/>Ejecuta scripts Batch, Speed, Sensor y FastAPI (:8000)"]
    end
  end

  ZK <-->|"TCP 2181"| KF
  INITK -->|"TCP kafka:29092"| KF
  PYENV <-->|"TCP kafka:29092"| KF
  PYENV <-->|"HTTP mlflow:5000"| MLC
  PYENV <-->|"TCP postgres:5432"| PGC
  GFC -->|"TCP postgres:5432"| PGC
  FS_CODE <-->|"Bind mount .:/app"| PYENV
  FS_DATA <-->|"Bind mounts de persistencia"| DockerNet
  BROWSER -->|"HTTP :3000 / :5001 / :8000"| DockerNet
```

**Dónde se ejecuta cada elemento y evidencia:**
- **Originalmente (`a2ca335`):** `docker-compose.yml` solo levantaba `zookeeper`, `kafka`, `postgres`, `grafana`, `mlflow` e `init-kafka`; exigía instalar Python 3.12 manualmente en el sistema operativo anfitrión (`README.md`, líneas 57–81).
- **Con la mejora en esta rama (`isaac-r-improvement`):** Se añadió el contenedor `python-env` (`lambda-architecture-python-env`, imagen oficial `python:3.12`) dentro de `docker-compose.yml`, donde se crea `/app/venv` y se ejecutan `train_model.py`, `query_api.py`, `sensor_simulador.py`, `raw_to_datalake.py`, `anomaly_detector.py` y `scheduler.py` aislados del Python del sistema anfitrión.

**Pendientes:** `main_launcher.py` requiere entorno gráfico (`tkinter`) y verifica puertos en `localhost`, por lo que su ejecución permanece en el anfitrión si se desea usar la GUI.

### Vista dinámica · recorrido de un escenario existente

**Escenario:** Transmisión de muestras ECG de `PACIENTE-100`, bifurcación en Kafka hacia Data Lake (Batch) e inferencia con ventana deslizante (Speed), y consulta consolidada en `/unified/PACIENTE-100` y Grafana.  
**Resultado esperado:** `raw_to_datalake.py` persiste todas las muestras en `data/datalake/YYYY-MM-DD/raw_ecg.jsonl`, `anomaly_detector.py` evalúa cada ventana de 100 muestras e inserta en `cardiac_anomalies`, `scheduler.py` actualiza `vitals_daily_batch` cada 60s, y tanto FastAPI como Grafana muestran ambas vistas.

```mermaid
sequenceDiagram
  autonumber
  participant SIM as "sensor_simulador.py"
  participant KF as "Kafka (ecg_raw)"
  participant DL as "raw_to_datalake.py"
  participant FS as "Data Lake (raw_ecg.jsonl)"
  participant DET as "anomaly_detector.py"
  participant ML as "MLflow (model_ecg)"
  participant SCH as "scheduler.py / batch_daily_processor.py"
  participant PG as "PostgreSQL (medical_iot)"
  participant API as "query_api.py / Grafana"

  DET->>ML: Carga modelo registrado models:/model_ecg/1
  SIM->>KF: Publica muestra JSON {patient_id, ecg_value, timestamp} cada 0.01s
  par Ruta Batch
    KF->>DL: Consume (auto_offset_reset='earliest')
    DL->>FS: Append línea en data/datalake/YYYY-MM-DD/raw_ecg.jsonl
  and Ruta Speed
    KF->>DET: Consume (auto_offset_reset='latest')
    DET->>DET: Ventana deslizante (100 muestras) -> IsolationForest.predict()
    DET->>PG: INSERT INTO cardiac_anomalies
  end
  SCH->>FS: Cada 60s lee raw_ecg.jsonl del día
  SCH->>PG: UPSERT agregaciones (count, mean, max, min) en vitals_daily_batch
  API->>PG: SELECT de vitals_daily_batch y cardiac_anomalies (Lambda Merge)
```

**Evidencia y resultado observado:**
- `batch/train_model.py` cargó `650,000` puntos (`6,500` ventanas), entrenó `IsolationForest` y registró `model_ecg` v1 en MLflow (`run_id: f6a94585439a4c0382511dd11d2290a9`).
- En PostgreSQL (`medical_iot`) se verificaron registros reales tanto en `cardiac_anomalies` (Speed Layer) como en `vitals_daily_batch` (Batch Layer, paciente `PACIENTE-100`).
- El dashboard `Medical_IOT` en Grafana (`http://localhost:3000/d/medical-iot-dashboard/medical-iot`) visualiza la serie continua de ECG, los puntos rojos de `ANOMALÍA` y la tabla histórica de `vitals_daily_batch`.

**Pendientes:** Ninguno para el flujo principal por terminal.

---

## 3. Problemas atendidos por las mejoras en esta rama

Durante la puesta en marcha del proyecto en Linux con Docker Compose se identificaron y corrigieron **7 problemas concretos de portabilidad, configuración, compatibilidad de dependencias y persistencia**:

| # | Problema observado y evidencia | Causa raíz | Mejora aplicada y archivo modificado |
|---|---|---|---|
| **1** | **Dependencia estricta de Python 3.12 en el host:** El proyecto exige Python 3.12 por extensiones C (`wfdb`, `numpy`, `scikit-learn`) y en el README original usaba comandos de Windows (`py -3.12`, `.\venv\Scripts\Activate.ps1`). | Falta de un contenedor de aplicación con Python 3.12 preconfigurado en `docker-compose.yml`. | Se agregó el servicio `python-env` (`lambda-architecture-python-env`, imagen `python:3.12`) en `docker-compose.yml` que crea `/app/venv`, instala `requirements.txt`, expone el puerto `8000` y configura las variables de red interna (`kafka:29092`, `postgres:5432`, `http://mlflow:5000`). |
| **2** | **Fallo en `batch/train_model.py` con MLflow 3.18.0 (`ghcr.io/mlflow/mlflow:latest`):**<br/>a) `403 Forbidden: Invalid Host header - possible DNS rebinding attack detected` al conectar a `http://mlflow:5000`.<br/>b) Uso de formato `skops` por defecto y bloqueo de deserialización de modelos (`MLFLOW_ALLOW_MODEL_CODE_EXECUTION`). | `ghcr.io/mlflow/mlflow:latest` y `mlflow>=2.10.0` instalan MLflow 3.18.0, que introdujo middleware de validación de `Host` (solo `localhost`), cambió el formato por defecto de `cloudpickle` a `skops` y bloqueó la ejecución de código al cargar modelos. | 1) En `docker-compose.yml` (`mlflow`): se añadieron `--allowed-hosts '*'` y `MLFLOW_SERVER_DISABLE_SECURITY_MIDDLEWARE=true`.<br/>2) En `docker-compose.yml` (`python-env`): se añadió `MLFLOW_ALLOW_MODEL_CODE_EXECUTION=true`.<br/>3) En `batch/train_model.py`: se especificó `serialization_format="cloudpickle"` en `mlflow.sklearn.log_model()`. |
| **3** | **Fallo al importar `wfdb` (`TypeError: unhashable type: 'ArrowStringArray'`):** Al ejecutar `python batch/train_model.py`, fallaba en `import wfdb` -> `ann_class_table.set_index(ann_class_table["extension"].values)`. | `requirements.txt` tenía `pandas>=2.0.0` sin cota superior, instalando `pandas 3.1.0`, donde las columnas de texto devuelven `ArrowStringArray` incompatible con `wfdb==4.1.2`. | En `requirements.txt` se acotó la versión a `pandas>=2.0.0,<3.0.0` (instalando `pandas 2.3.3`). |
| **4** | **Desfase de 6 horas en Grafana (`Last 5 minutes` vacío):** Los datos insertados desde el contenedor `python-env` no aparecían en la ventana de los últimos 5 minutos en Grafana. | Las consultas SQL del proyecto usan `timestamp AT TIME ZONE 'America/Mexico_City'`, pero el contenedor `python:3.12` usaba `UTC` por defecto en `datetime.now()`. | Se agregó `TZ=America/Mexico_City` a las variables de entorno de `python-env` en `docker-compose.yml`. |
| **5** | **Caída del contenedor `kafka` (`Exited (1)`) al reiniciar servicios:** Log de Kafka: `KeeperException$NodeExistsException: KeeperErrorCode = NodeExists` para `/brokers/ids/1`. | Cuando Kafka reiniciaba rápido, ZooKeeper aún retenía la sesión efímera anterior de `/brokers/ids/1` y Kafka terminaba sin volver a intentarlo por no tener política `restart`. | Se agregó `restart: unless-stopped` a los servicios `zookeeper` y `kafka` en `docker-compose.yml`. |
| **6** | **Falta de archivos iniciales `.env` y `batch/mlflow.db` (o creación errónea de `mlflow.db` como directorio por Docker):** En un clon limpio o tras `clean_project.py`, si no existían `.env` o `batch/mlflow.db`, el arranque fallaba o requería pasos manuales con problemas de permisos `root`. | El montaje directo `- ./batch/mlflow.db:/mlflow.db` hacía que Docker creara un directorio si el archivo no existía, y los archivos creados por contenedores pertenecían a `root` sin escritura para el usuario del host. | En `docker-compose.yml`:<br/>1) `python-env` copia `.env` desde `.env.example` si no existe y aplica `chmod 666`.<br/>2) `mlflow` monta `./batch:/batch` (en lugar del archivo suelto) y tanto `mlflow` como `python-env` crean `batch/mlflow.db` vacío con `touch` y `chmod 666` si no existe. |
| **7** | **Pérdida del trabajo en Grafana (Data Sources y Dashboards) al recrear el contenedor:** Al reiniciar/recrear `grafana`, se perdían la conexión a PostgreSQL y el dashboard `Medical_IOT`. | El servicio `grafana` en `docker-compose.yml` no tenía volumen persistente para `/var/lib/grafana`. | Se agregó `volumes: - ./data/grafana:/var/lib/grafana` y `user: "0"` al servicio `grafana` en `docker-compose.yml`, y se añadió `data/grafana/` en `.gitignore`. |

---

## 4. Alcance, impacto en las vistas y preservación arquitectónica

- **Qué sí se cambió:**
  - `docker-compose.yml`: adición del contenedor `python-env` (Python 3.12), auto-creación de `.env` y `batch/mlflow.db` con `chmod 666`, compatibilidad con MLflow 3.x, `restart: unless-stopped` en Kafka/ZooKeeper, zona horaria `TZ=America/Mexico_City` y persistencia de Grafana en `./data/grafana`.
  - `requirements.txt`: restricción `pandas>=2.0.0,<3.0.0`.
  - `batch/train_model.py`: parámetro `serialization_format="cloudpickle"` en `mlflow.sklearn.log_model()`.
  - `.gitignore`: exclusión de `data/grafana/`.
- **Qué quedó fuera (exclusiones explícitas):**
  - No se modificó la lógica de negocio ni los algoritmos de la Speed Layer (`streaming/anomaly_detector.py`), del Ingestor al Data Lake (`streaming/raw_to_datalake.py`), del Procesador Batch (`batch/batch_daily_processor.py`, `batch/scheduler.py`), del Simulador (`data_sources/sensor_simulador.py`) ni de la Query API (`serving/query_api.py`).
- **Interfaces, formatos y responsabilidades conservadas:**
  - Contrato de mensajes en Kafka (tópico `ecg_raw` con JSON `{"patient_id", "ecg_value", "timestamp"}`).
  - Formato y particionado del Master Dataset (`data/datalake/YYYY-MM-DD/raw_ecg.jsonl`).
  - Esquema de las tablas `cardiac_anomalies` y `vitals_daily_batch` en PostgreSQL (`medical_iot`).
  - Endpoints REST de la Serving Layer (`/`, `/realtime`, `/batch`, `/summary`, `/unified/{patient_id}`).
- **Efecto en la vista estática:** **Sin cambios estructurales.** Los módulos Python, sus responsabilidades y contratos de entrada/salida permanecen idénticos.
- **Efecto en la vista física:** **Sí cambia (mejora de despliegue y portabilidad).** Se incorpora el contenedor `python-env` (`lambda-architecture-python-env`) a la red de Docker Compose, el volumen `./data/grafana:/var/lib/grafana` en `grafana` y el montaje `./batch:/batch` en `mlflow`.
- **Efecto en la vista dinámica:** **Sin cambios en el flujo de datos del escenario.** Solo se añade la secuencia automática de pre-arranque al levantar contenedores (creación de `.env`, `batch/mlflow.db`, `/app/venv` e instalación de `requirements.txt`).
- **Riesgo principal y cómo se redujo:**
  - *Riesgo:* Que los archivos creados por el contenedor (`.env`, `batch/mlflow.db`) quedaran bloqueados para edición desde el usuario del host Linux o que Grafana fallara por permisos del UID `472` sobre `./data/grafana`.
  - *Mitigación:* Se aplicó `chmod 666` a `.env` y `batch/mlflow.db`, y `user: "0"` en el servicio `grafana`.

---

## 5. Cómo se comprueba que las mejoras funcionan (Criterios de aceptación y verificación)

| # | Mejora / Criterio observable | Comando o procedimiento de comprobación | Resultado esperado y observado |
|---|---|---|---|
| **1** | **Auto-creación de `.env` y `batch/mlflow.db` con permisos globales de lectura/escritura (`rw-rw-rw-`)** | ```bash\ndocker compose up -d\nls -la .env batch/mlflow.db\n``` | Ambos archivos existen en el workspace con permisos `-rw-rw-rw-` (`666`) y `batch/mlflow.db` es un archivo regular (no un directorio). |
| **2** | **Entorno Python 3.12 funcional con `pandas < 3.0` y entrenamiento exitoso en MLflow 3.18** | ```bash\ndocker exec -it lambda-architecture-python-env python batch/train_model.py\n``` | Carga `650,000` puntos de `data/raw/100` sin error `ArrowStringArray`, entrena 6,500 ventanas, se conecta a `http://mlflow:5000` sin error `403 Invalid Host header` y registra `model_ecg` con `✅ Modelo entrenado y registrado en MLflow como 'model_ecg'`. |
| **3** | **Estabilidad de Kafka ante reinicios** | ```bash\ndocker compose ps\ndocker logs --tail 20 lambda-architecture-kafka-1\n``` | El contenedor `kafka` permanece en estado `Up` (`0.0.0.0:9092->9092/tcp`) con política `restart: unless-stopped`. |
| **4** | **Ejecución del flujo Lambda completo (Speed, Batch y Serving Layer) dentro del contenedor Python 3.12** | ```bash\ndocker exec -d lambda-architecture-python-env python serving/query_api.py\ndocker exec -d lambda-architecture-python-env python data_sources/sensor_simulador.py\ndocker exec -d lambda-architecture-python-env python streaming/raw_to_datalake.py\ndocker exec -d lambda-architecture-python-env python streaming/anomaly_detector.py\ndocker exec -d lambda-architecture-python-env python batch/scheduler.py\ncurl http://localhost:8000/unified/PACIENTE-100\n``` | La API en `http://localhost:8000/unified/PACIENTE-100` responde con JSON que combina `historical_trend_batch` (de `vitals_daily_batch`) y `critical_alerts_today_speed` (de `cardiac_anomalies`). |
| **5** | **Persistencia del dashboard y Data Source en Grafana** | ```bash\ndocker compose restart grafana\n```\nLuego abrir `http://localhost:3000/d/medical-iot-dashboard/medical-iot?orgId=1&from=now-5m&to=now&refresh=5s` | Los datos se conservan en `./data/grafana`; tras reiniciar el contenedor, el Data Source `PostgreSQL` y el dashboard `Medical_IOT` siguen presentes y grafican los últimos 5 minutos en hora `America/Mexico_City`. |

---

## 6. Revisión de este avance

- [x] Confirmé rama (`isaac-r-improvement`), commit (`a2ca335`) y cambios que no debo sobrescribir.
- [x] Las vistas describen el sistema actual y tienen evidencia en código y configuración.
- [x] Los problemas atendidos están sustentados en errores reales observados durante la ejecución en Linux + Docker.
- [x] Las mejoras tienen alcance acotado y exclusiones explícitas.
- [x] Las pruebas y comandos de verificación están documentados y comprobados.
- [x] Se preservaron todas las responsabilidades, interfaces y contratos de la Arquitectura Lambda.
