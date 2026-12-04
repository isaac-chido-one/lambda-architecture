# Reporte individual de mejora arquitectónica con apoyo de un LLM

> **Cómo llenar este reporte:** conserva los encabezados y completa cada campo con información verificable. Puedes pedir a tu agente que prepare borradores o diagramas, pero debes revisar cada afirmación contra el repositorio y el entorno donde trabajaste. Sustituye las instrucciones entre corchetes. Si no tienes el dato o no pudiste probarlo, escribe `PENDIENTE` o `NO PROBADO` y explica por qué; no inventes resultados. Incluye diagramas Mermaid que se rendericen en GitHub o VS Code, o adjunta una imagen con su descripción textual.
>
> **Responsabilidad individual:** aunque el código o una propuesta se haya desarrollado en equipo, este archivo lo completa cada estudiante con su análisis personal. Usa el repositorio compartido como fuente, pero explica con tus palabras qué hace la mejora y cómo verificaste su efecto.

## 1. Datos de identificación y versión evaluada

| Dato | Información |
|---|---|
| Nombre de quien entrega | Salomón Isaac Rojas Montoya |
| Grupo y equipo, si aplica | `NO APLICA` Idividual |
| Repositorio o copia evaluada | `https://github.com/jrruiz68/lambda-architecture.git` · copia local `/home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture` |
| Rama | `master` *(integrando la rama previa `isaac-r-improvement`)* |
| Commit inicial | `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` (`a2ca335`, 2026-09-08) |
| Commit final | `6bebc9ec29ca6edfb25234a6cf6fb90e4914d4ba` (`6bebc9e`, 2026-12-03) *(Nota: tras registrar este reporte y la actualización final de `ARQUITECTURA.md`, actualizar este campo si se crea un commit de cierre)* |
| Fecha de elaboración | `2026-12-03` |
| Agente/modelo y forma de acceso | Antigravity IDE Agent (acceso con lectura/edición del workspace y ejecución en terminal Bash y Docker comprobadas) |
| Sistema operativo usado | Linux Mint 21 (Vanessa) · Kernel `5.15.0-204-generic` · `x86_64` |

## 2. Resumen ejecutivo

- **Necesidad o problema observado:** Al desplegar y operar el proyecto en Linux con Docker Compose surgieron dos grupos de problemas comprobados: (1) barreras de portabilidad, compatibilidad y persistencia (dependencia estricta de Python 3.12 ausente en el host con Python 3.10.12, incompatibilidad de `pandas 3.1.0` con `wfdb==4.1.2`, cambios de seguridad/serialización en `MLflow 3.18.0`, desfase horario UTC vs. `America/Mexico_City` en Grafana, caída de Kafka por `NodeExistsException` en ZooKeeper, creación manual de `.env`/`batch/mlflow.db` y pérdida de dashboards al reiniciar Grafana); y (2) ausencia de una herramienta de diagnóstico ejecutable que valide prerrequisitos, dependencias y salud real de servicios antes de arrancar el pipeline.
- **Mejora propuesta e implementada:** Primero se incorporaron los ajustes de portabilidad y contenerización en `docker-compose.yml`, `requirements.txt`, `batch/train_model.py` y `.gitignore` (commit `1aeb489`), y como mejora acotada principal se diseñó e implementó `tools/doctor.py` (usando únicamente la biblioteca estándar de Python, con modo `--json` y códigos de salida documentados) junto con su suite de 8 pruebas unitarias en `tests/test_doctor.py` (commit `6bebc9e`).
- **Resultado comprobado:** El entrenamiento en `batch/train_model.py` registró `model_ecg` v1 en MLflow (`650,000` muestras / `6,500` ventanas), las tablas `cardiac_anomalies` y `vitals_daily_batch` se poblaron en PostgreSQL, el dashboard `Medical_IOT` persistió en `./data/grafana`, las 8 pruebas de `tests/test_doctor.py` pasaron tanto en anfitrión (`Python 3.10.12`) como en el contenedor (`Python 3.12.16`), y `tools/doctor.py` validó en vivo la diferencia entre puerto abierto (`localhost:8000`) y respuesta HTTP real (`Connection reset by peer` cuando FastAPI estaba detenido).
- **Limitación más importante:** Las pruebas solo se ejecutaron en **Linux Mint 21 (`x86_64`)** y en el contenedor **Linux `python:3.12`** (`NO PROBADO` en Windows ni macOS); además, `tools/doctor.py` solo comprueba apertura de puerto TCP para Kafka y PostgreSQL (no tópicos internos, credenciales SQL ni tablas) y no sustituye una prueba de integración de extremo a extremo.

## 3. Estado inicial y alcance

### 3.1 Estado del proyecto antes de intervenir

- **Commit y rama de partida:** Commit `a2ca335` (`2026-09-08`, rama inicial `isaac-r-improvement`, posteriormente fusionada en `master` en `1aeb489`).
- **Cambios locales previos que se conservaron:** En la fase de mejora `tools/doctor.py` (sobre `1aeb489`), se conservaron intactos los cambios ya fusionados en `docker-compose.yml` (incluyendo el renombrado del contenedor a `lambda-architecture-python-env`), `requirements.txt`, `batch/train_model.py`, `.gitignore`, `AGENTS.md` y el ajuste local en `README.md`.
- **Entorno donde se inspeccionó y ejecutó:** Linux Mint 21 (`Linux 5.15.0-204-generic x86_64`), shell `bash`, Python del anfitrión `3.10.12` (`/usr/bin/python3`), Docker `29.10.1` (`c48360f`), Docker Compose `v2.10.2`, y contenedor `lambda-architecture-python-env` con Python `3.12.16` (`/app/venv/bin/python`).
- **Comportamiento inicial que se observó:**
  - En el commit `a2ca335`, `docker-compose.yml` solo levantaba 6 servicios de infraestructura (`zookeeper`, `kafka`, `postgres`, `grafana`, `mlflow`, `init-kafka`) y el `README.md` indicaba comandos de Windows (`py -3.12 -m venv venv`, `.\venv\Scripts\Activate.ps1`).
  - Al instalar `requirements.txt` en Python 3.12, `pandas>=2.0.0` instaló `pandas 3.1.0`, provocando `TypeError: unhashable type: 'ArrowStringArray'` al importar `wfdb==4.1.2` en `batch/train_model.py`.
  - Con `ghcr.io/mlflow/mlflow:latest` (`3.18.0`), las peticiones entre contenedores (`http://mlflow:5000`) quedaban sujetas al middleware de validación de `Host` y al formato por defecto `skops`.
  - Al recrear Kafka rápido, falló con `KeeperException$NodeExistsException` sobre `/brokers/ids/1` y quedó en `Exited (1)`.
  - Grafana perdía Data Source y dashboard al reiniciar por carecer de volumen persistente.

### 3.2 Alcance de la mejora

- **Problema y evidencia:**
  1. *Portabilidad y arranque reproducible (`1aeb489`):* errores reproducibles en `batch/train_model.py`, `kafka`, `mlflow` y `grafana` al levantar el stack en Linux Mint 21.
  2. *Diagnóstico ejecutable (`6bebc9e`, Propuesta 5):* múltiples prerrequisitos silenciosos (Python 3.12, divergencia entre nombres `pip` e `import` como `kafka-python-ng` → `kafka` y `scikit-learn` → `sklearn`, `pandas < 3.0`, archivos MIT-BIH `100.dat`/`100.hea`, placeholders en `.env`, `batch/mlflow.db` creado como directorio y servicios parcialmente disponibles) sin una herramienta de solo lectura para detectarlos antes de ejecutar el pipeline.
- **Persona, proceso o calidad beneficiada:** Estudiantes e integrantes del equipo que clonan, despliegan o depuran el proyecto; mejora directamente la **observabilidad/diagnosticabilidad**, la **portabilidad** y la **documentación ejecutable**.
- **Qué sí incluye:**
  - Contenedor `python-env` (`lambda-architecture-python-env`) con Python 3.12, auto-creación de `.env` y `batch/mlflow.db` (`chmod 666`), `TZ=America/Mexico_City`, persistencia de Grafana (`./data/grafana`), `restart: unless-stopped` en ZooKeeper/Kafka, `pandas>=2.0.0,<3.0.0` y `serialization_format="cloudpickle"` en `batch/train_model.py`.
  - Herramienta de diagnóstico de solo lectura `tools/doctor.py` (solo biblioteca estándar de Python) con salida legible, `--json`, `--root`, `--timeout`, `--require-services`, `--skip-services` y códigos de salida `0`, `1`, `2`.
  - Suite de 8 pruebas unitarias en `tests/test_doctor.py` usando `tempfile.TemporaryDirectory` y `unittest.mock`.
- **Qué queda fuera:**
  - No se modificó la lógica ni los contratos de `data_sources/sensor_simulador.py`, `streaming/raw_to_datalake.py`, `streaming/anomaly_detector.py`, `batch/batch_daily_processor.py`, `batch/scheduler.py` ni `serving/query_api.py`.
  - `tools/doctor.py` no instala paquetes, no corrige configuraciones automáticamente, no imprime secretos de `.env` y no ejecuta consultas SQL ni operaciones sobre tópicos Kafka.
- **Criterios de aceptación definidos antes de implementar `tools/doctor.py`:**
  1. Detectar prerrequisitos ausentes (`data/raw/100.dat`, `.env`) y anomalías (`batch/mlflow.db` como directorio, `pandas >= 3.0`) mediante pruebas en directorio temporal sin borrar archivos reales.
  2. No imprimir ni serializar valores secretos de `.env` ni en consola ni en `--json`.
  3. Distinguir "Docker no instalado" de "daemon inaccesible" y separar conectividad TCP ("puerto abierto") de respuesta HTTP de aplicación.
  4. Resolver rutas respecto a la raíz del proyecto sin depender del directorio de trabajo (`CWD`), con coherencia exacta entre salida legible y `--json`.

### 3.3 Decisión de diseño

| Alternativa considerada | Ventaja | Costo o riesgo | Decisión |
|---|---|---|---|
| **Alternativa A: Script `tools/doctor.py` en biblioteca estándar de Python + `tests/test_doctor.py`** | Cero dependencias externas (corre en anfitrión sin `venv` y en el contenedor Python 3.12); portable; salida humana y `--json`; verificable con `unittest` y dobles de prueba. | Al limitarse a la stdlib, para Kafka y PostgreSQL solo comprueba socket TCP y no protocolo interno (se declara como límite). | **Elegida** por ser autónoma, portable, de solo lectura y sin impacto sobre las capas del pipeline Lambda. |
| **Alternativa B: Script Bash (`curl`/`nc`/`jq`) o checklist manual en Markdown** | Implementación inicial más corta. | Acoplada a herramientas de Linux, no portable a Windows/PowerShell, no verifica módulos importables de Python y difícil de probar con `unittest`. | **Descartada** por menor portabilidad y verificabilidad. |

**Decisión final del estudiante/equipo:** Se eligió y autorizó la Propuesta 5 (`tools/doctor.py` y `tests/test_doctor.py`) sobre los ajustes previos de contenerización/portabilidad ya integrados en `1aeb489`, tras presentar el plan, los archivos afectados y el impacto por vista.  
**Contratos o límites que se debían preservar:**
- Tópico Kafka `ecg_raw` y formato de evento JSON (`{"patient_id", "ecg_value", "timestamp"}`).
- Formato *append-only* y particionado diario del Data Lake (`data/datalake/YYYY-MM-DD/raw_ecg.jsonl`).
- Esquema de tablas PostgreSQL `cardiac_anomalies` y `vitals_daily_batch` en `medical_iot`.
- Modelo registrado `model_ecg` en MLflow (`window_size=100`).
- Endpoints REST de `serving/query_api.py` (`/`, `/realtime`, `/batch`, `/summary`, `/unified/{patient_id}`).

## 4. Arquitectura antes y después

Las tres vistas siguientes corresponden a la **versión final (`master`, commit `6bebc9e`)**, diferenciando los componentes ya existentes en `a2ca335` de los elementos incorporados en `1aeb489` y `6bebc9e`.

### 4.1 Vista estática: componentes y dependencias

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

| Elemento del diagrama | Responsabilidad observada | Archivo, función o configuración | Cambio realizado |
|---|---|---|---|
| `Simulador de Sensor` | Lee canal 0 de MIT-BIH (`data/raw/100`) y publica JSON en `ecg_raw` cada `0.01s`. | `data_sources/sensor_simulador.py` (`run_sensor`) | **No** (conservado íntegro). |
| `Ingestor Data Lake` | Consume `ecg_raw` con `auto_offset_reset='earliest'` y escribe `raw_ecg.jsonl`. | `streaming/raw_to_datalake.py` (`run_datalake_ingestion`) | **No** (conservado íntegro). |
| `Detector de Anomalías` | Mantiene `deque(maxlen=100)` por paciente, predice con `model_ecg` e inserta en `cardiac_anomalies`. | `streaming/anomaly_detector.py` (`run_anomaly_detector`, `DatabaseManager`) | **No** (conservado íntegro). |
| `Entrenador de Modelo` | Segmenta 650,000 muestras en 6,500 ventanas y registra `IsolationForest` como `model_ecg`. | `batch/train_model.py` (`train`) | **Sí** (`1aeb489`): agregó `serialization_format="cloudpickle"` para MLflow 3.18. |
| `Procesador Diario Batch` y `Orquestador Batch` | Cada 60s agrega `raw_ecg.jsonl` (`count`, `mean`, `max`, `min`) y hace `UPSERT` en `vitals_daily_batch`. | `batch/scheduler.py` (`iniciar_scheduler`), `batch/batch_daily_processor.py` (`run_batch_processor`) | **No** (conservados íntegros). |
| `Query API (FastAPI)` | Expone `/`, `/realtime`, `/batch`, `/summary` y `/unified/{patient_id}` leyendo PostgreSQL. | `serving/query_api.py` (`get_realtime_view`, `get_batch_view`, `get_unified_view`) | **No** (conservado íntegro). |
| `Diagnóstico de Solo Lectura` | Inspecciona entorno, archivos requeridos, módulos Python, Docker y endpoints TCP/HTTP con `--json`. | `tools/doctor.py` (`build_report`, `check_*`, `main`) | **Sí** (`6bebc9e`): componente auxiliar nuevo. |
| `Pruebas Unitarias` | Verifica detecciones de fallos, no fuga de secretos e independencia de `CWD`. | `tests/test_doctor.py` (8 pruebas `unittest`) | **Sí** (`6bebc9e`): suite de pruebas nueva. |

**Descripción y evidencia:** Cada flecha del diagrama corresponde a llamadas reales verificadas en el código fuente (`wfdb.rdrecord`, `KafkaProducer.send`, `KafkaConsumer`, `mlflow.sklearn.log_model`/`load_model`, `psycopg2.connect`, `subprocess.run`) y, para `tools/doctor.py`, a operaciones de solo lectura (`Path.is_file`, `importlib.util.find_spec`, `socket.create_connection`, `urllib.request.urlopen`).

### 4.2 Vista física: despliegue y entorno de ejecución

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

| Nodo o entorno | Elementos que ejecuta/aloja | Tecnología y versión confirmadas | Evidencia o estado |
|---|---|---|---|
| **Anfitrión Linux** | Docker Engine/Compose, almacenamiento bind-mount (`./data/*`, `./batch/*`), `tools/doctor.py`, `tests/test_doctor.py`, `main_launcher.py` (GUI). | Linux Mint 21 (`5.15.0-204-generic x86_64`), Python `3.10.12`, Docker `29.10.1`, Compose `v2.10.2`. | Comprobado con `uname -srm`, `docker --version`, `python3 tools/doctor.py`. |
| **Contenedor `lambda-architecture-python-env`** | Entorno `/app/venv`, scripts Batch/Speed/Sensor/Serving (`:8000`), `tools/doctor.py` y `tests/test_doctor.py`. | `python:3.12` (`3.12.16`), `pandas 2.3.3`, `wfdb 4.1.2`, `kafka-python-ng 2.2.2`, `mlflow 3.18.0`, `scikit-learn 1.9.1`, `fastapi 0.162.0`. | `docker-compose.yml` y salida real de `docker exec lambda-architecture-python-env python tools/doctor.py`. |
| **Contenedores `zookeeper` / `kafka` / `init-kafka`** | Bus de mensajería y creación inicial de tópicos (`ecg_raw`, `vital_signs`). | `confluentinc/cp-zookeeper:7.4.0`, `confluentinc/cp-kafka:7.4.0`. | `docker-compose.yml` (`restart: unless-stopped`), `docker ps`. |
| **Contenedor `postgres`** | Base de datos `medical_iot` (`cardiac_anomalies`, `vitals_daily_batch`). | `postgres:15` (persistido en `./data/postgres`). | `docker-compose.yml`, consultas verificadas vía `psycopg2`. |
| **Contenedor `mlflow`** | Tracking Server y Model Registry (`model_ecg`). | `ghcr.io/mlflow/mlflow:latest` (`3.18.0`), SQLite `/batch/mlflow.db`, `/mlruns`. | `docker-compose.yml`, `GET http://mlflow:5000/health` → `HTTP 200`. |
| **Contenedor `grafana`** | Dashboard `Medical_IOT` y Data Source PostgreSQL. | `grafana/grafana:10.0.0` (`user: "0"`, persistido en `./data/grafana`). | `docker-compose.yml`, `GET http://grafana:3000/api/health` → `HTTP 200`. |

**Descripción, diferencias entre entornos y evidencia:** El contenedor `lambda-architecture-python-env` aísla el requisito de Python 3.12 y resuelve los servicios por nombres internos de Docker (`kafka:29092`, `postgres:5432`, `http://mlflow:5000`, `http://grafana:3000`), mientras que el anfitrión accede vía `localhost` (`9092`, `5432`, `5001`, `3000`, `8000`) y es el único nodo donde reside el daemon de Docker y el servidor gráfico X11 para `main_launcher.py`. No se probó en Windows ni macOS.

### 4.3 Vista dinámica: escenario en tiempo de ejecución

**Escenario elegido:** Ejecución del diagnóstico previo del entorno (`tools/doctor.py`) desde un directorio externo (`/tmp`) dentro de `lambda-architecture-python-env` y desde el anfitrión Linux con la infraestructura Docker encendida y `serving/query_api.py` detenido.  
**Resultado esperado:** El script resuelve la raíz del repositorio sin depender del directorio actual (`CWD`), valida archivos y claves de `.env` sin exponer secretos, evalúa los 10 módulos Python (`pandas < 3.0`), adapta la comprobación de Docker según esté en anfitrión o contenedor, separa conectividad TCP de salud HTTP y emite un reporte coherente en consola y `--json`.  
**Resultado observado:**
- Dentro de `lambda-architecture-python-env` desde `/tmp` (`--json`): `project_root=/app`, `OK=22 | WARN=2 | FAIL=0 | SKIP=1`, código de salida `0`.
- En el anfitrión (`python3 tools/doctor.py`): Docker CLI y daemon `OK`, MLflow y Grafana `HTTP 200`, Kafka y PostgreSQL TCP `OK` con `app_check="not_checked"`, y `Serving Layer (FastAPI)` marcado como `FAIL` porque el puerto `localhost:8000` aceptó TCP (publicado por Docker) pero falló en HTTP con `[Errno 104] Connection reset by peer`.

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
  DOC->>DOC: default_project_root() resuelve raíz desde __file__
  DOC->>FS: check_project_files() valida docker-compose.yml, requirements.txt, 100.dat/hea, batch/mlflow.db y claves de .env
  FS-->>DOC: Existencia, tamaños, tipo archivo/dir y endpoints no secretos
  DOC->>PY: check_python_modules() valida Python 3.12, find_spec() de 10 módulos y pandas < 3.0
  PY-->>DOC: Estados OK / WARN / FAIL y versiones instaladas
  alt En anfitrión (docker en PATH)
    DOC->>DKR: docker --version, docker compose version, docker info (timeout 2.0s)
    DKR-->>DOC: CLI disponible y estado real del daemon
  else En contenedor (/.dockerenv sin docker)
    DOC->>DOC: Registra docker.cli como SKIP con acción sugerida
  end
  par Sondeo TCP (protocolo interno no comprobado)
    DOC->>NET: socket.create_connection() a Kafka y PostgreSQL
    NET-->>DOC: tcp_reachable (app_check='not_checked' explícito)
  and Sondeo TCP + HTTP de aplicación
    DOC->>NET: TCP + urllib GET a MLflow (/health), Grafana (/api/health), FastAPI (/)
    NET-->>DOC: tcp_reachable + código HTTP (detecta puerto abierto con fallo HTTP como FAIL)
  end
  DOC-->>USR: Reporte texto o JSON + límites declarados + exit_code (0 o 1)
```

**Descripción y evidencia por paso:**
- Pasos 1–4: `default_project_root()` y `check_project_files()` en `tools/doctor.py` resuelven archivos desde `Path(__file__).resolve().parent.parent`; `parse_env_metadata()` omite valores de `DB_USER` y `DB_PASSWORD` (comprobado en `test_env_never_leaks_secret_values`).
- Pasos 5–6: `check_python_modules()` usa `importlib.util.find_spec()` e `importlib.metadata.version()` con mapeo explícito `REQUIRED_MODULES` y regla `pandas < 3`.
- Pasos 7–10: `check_docker()` distingue binario ausente (`FAIL`), ejecución en contenedor (`SKIP`) y daemon inaccesible (`WARN`).
- Pasos 11–15: `check_services()` ejecuta `_check_tcp_port()` y luego `_check_http_endpoint()` para servicios HTTP; la ejecución real desde el anfitrión confirmó el escenario de puerto TCP abierto con error HTTP (`Connection reset by peer` en `:8000`).
- El escenario principal del pipeline Lambda (sensor → Kafka → Data Lake / Speed Layer → PostgreSQL → FastAPI/Grafana) permanece sin cambios y está detallado en `docs/laboratorio_llm/ARQUITECTURA.md` (Escenario A).

### 4.4 Correspondencia y efecto de la mejora

| Elemento o relación modificada | Vista estática | Vista física | Vista dinámica | Evidencia en código/prueba |
|---|---|---|---|---|
| `tools/doctor.py` y `tests/test_doctor.py` (`6bebc9e`) | Añade módulo auxiliar de diagnóstico de solo lectura y su suite de pruebas; sin cambios en capas Lambda. | Sin cambios en contenedores/puertos; corre en anfitrión y en `lambda-architecture-python-env`. | Incorpora flujo auxiliar bajo demanda (Escenario B); no altera el flujo de telemetría Lambda (Escenario A). | `tools/doctor.py`, `tests/test_doctor.py`, 8/8 `unittest` OK y ejecuciones reales. |
| Contenedor `python-env` + ajustes `docker-compose.yml` (`1aeb489`) | Sin cambios en responsabilidades lógicas de los módulos Python. | Incorpora contenedor `lambda-architecture-python-env` (`python:3.12.16`), volumen `./data/grafana`, montaje `./batch:/batch`, `TZ=America/Mexico_City` y `restart: unless-stopped`. | Añade pre-inicialización automática de `.env`, `batch/mlflow.db` y `/app/venv` al hacer `docker compose up -d`. | `docker-compose.yml`, entrenamiento exitoso en `batch/train_model.py`, persistencia de Grafana. |
| `requirements.txt` y `batch/train_model.py` (`1aeb489`) | Acota `pandas>=2.0.0,<3.0.0` y fija `serialization_format="cloudpickle"`. | Sin cambios de nodos; evita error en tiempo de ejecución dentro de Python 3.12 + MLflow 3.18. | Permite completar el paso de entrenamiento y registro de `model_ecg` v1. | `requirements.txt`, `batch/train_model.py`, log de registro `model_ecg` v1. |

**Coherencia entre las vistas:** Los nombres de módulos (`tools/doctor.py`, `batch/train_model.py`, `serving/query_api.py`), contenedores (`lambda-architecture-python-env`, `kafka`, `postgres`, `mlflow`, `grafana`) y puertos (`9092`/`29092`, `5432`, `5001`/`5000`, `3000`, `8000`) coinciden en las tres vistas y reflejan el commit `6bebc9e`.  
**Pendientes o inferencias:** El tópico `vital_signs` existe en `init-kafka` (`docker-compose.yml`) pero no tiene productor ni consumidor en el código actual; se mantiene sin tocar. La compatibilidad en Windows y macOS queda como `NO PROBADO`.

## 5. Implementación y cuidado de la arquitectura

### 5.1 Cambios realizados

| Archivo | Cambio realizado | Razón | Efecto arquitectónico esperado |
|---|---|---|---|
| `tools/doctor.py` | Creación de CLI de diagnóstico de solo lectura (`--json`, `--root`, `--timeout`, `--require-services`, `--skip-services`, códigos `0`/`1`/`2`). | Detectar prerrequisitos ausentes, conflictos de dependencias y salud real de servicios antes de operar el pipeline. | Añade utilidad auxiliar desacoplada en la vista estática y flujo de pre-chequeo en la dinámica; cero impacto en el pipeline Lambda. |
| `tests/test_doctor.py` | Creación de 8 pruebas unitarias aisladas con `tempfile.TemporaryDirectory` y `unittest.mock`. | Verificar detección de fallos sin borrar archivos reales y garantizar no fuga de secretos ni dependencia de `CWD`. | Protege la herramienta de diagnóstico mediante pruebas reproducibles en anfitrión y contenedor. |
| `docker-compose.yml` | Alta de `python-env` (`lambda-architecture-python-env`), auto-creación `chmod 666` de `.env` y `batch/mlflow.db`, persistencia `./data/grafana`, `TZ=America/Mexico_City`, compatibilidad MLflow 3.18 y `restart: unless-stopped` en Kafka/ZooKeeper. | Resolver problemas de portabilidad en Linux, permisos, reinicios de Kafka, zona horaria y pérdida de dashboards en Grafana. | Actualiza la vista física de despliegue preservando intactas las interfaces entre servicios. |
| `requirements.txt` | Restricción `pandas>=2.0.0,<3.0.0`. | Evitar instalación de `pandas 3.1.0` incompatible con `wfdb==4.1.2`. | Mantiene operativo el entorno Python 3.12 sin cambiar la arquitectura. |
| `batch/train_model.py` | Especificación de `serialization_format="cloudpickle"` en `mlflow.sklearn.log_model()`. | Compatibilidad con MLflow 3.18.0 (que cambió el formato por defecto a `skops`). | Mantiene el contrato del modelo `model_ecg` consumido por la Speed Layer. |
| `.gitignore` | Inclusión de `data/grafana/`. | Evitar versionar archivos internos de Grafana persistidos en el host. | Higiene de repositorio sin efecto en ejecución. |
| `AGENTS.md` y `docs/laboratorio_llm/*` | Integración de acuerdos de trabajo y documentación (`ARQUITECTURA.md`, `AVANCE_SABADO.md`, `PROPUESTA.md`, `PRUEBAS.md`, `CONTEXTO.md`, `REPORTE_INDIVIDUAL.md`). | Mantener trazabilidad de decisiones, vistas y resultados reales. | Documentación alineada con el código y pruebas ejecutadas. |

- **Responsabilidad que se mantuvo o se reasignó:** Todas las responsabilidades de Ingesta, Speed Layer, Batch Layer y Serving Layer se mantuvieron en sus módulos originales. La responsabilidad de verificar el entorno se ubicó en el nuevo módulo auxiliar `tools/doctor.py`.
- **Interfaces/formato/configuración que se conservaron:** Se preservaron el tópico `ecg_raw`, el formato JSON del sensor, la estructura JSONL de `data/datalake/`, las tablas `cardiac_anomalies` y `vitals_daily_batch`, el nombre del modelo `model_ecg` y las rutas HTTP de `serving/query_api.py` (evidencia: `git diff --stat a2ca335..6bebc9e` confirma cero modificaciones en `data_sources/`, `streaming/`, `serving/`, `batch/batch_daily_processor.py` y `batch/scheduler.py`).
- **Cambios descartados por quedar fuera de alcance:** Modificación de `serving/query_api.py` para añadir `/health/live` y `/health/ready`, refactor del simulador CLI, aprovisionamiento declarativo de Grafana y reparaciones automáticas dentro de `tools/doctor.py`.
- **Revisión del diff:** Durante la verificación en `lambda-architecture-python-env`, se detectó que `test_services_separate_tcp_open_from_app_health` dependía implícitamente de `os.environ` (en el contenedor `MLFLOW_URI` apunta a `:5000` y no a `:5001`) y que la vista previa del cuerpo HTTP de Grafana introducía saltos de línea; ambos hallazgos se corrigieron (`mock.patch.dict(os.environ, {}, clear=True)` y compactación de espacios en `body_preview`) antes del commit `6bebc9e`.

### 5.2 Pruebas y comprobaciones

| Comando o paso reproducible | Entorno | Resultado esperado | Resultado observado | Evidencia/archivo | Estado |
|---|---|---|---|---|---|
| *(Automatizada — unitaria)* `python3 -m unittest discover -s tests -v` | Anfitrión Linux Mint 21, Python `3.10.12` | 8 pruebas en `OK`, código `0` | `Ran 8 tests in 2.826s — OK` | `tests/test_doctor.py`, `docs/laboratorio_llm/PRUEBAS.md` | **PASA** |
| *(Automatizada — unitaria)* `docker exec lambda-architecture-python-env python -m unittest discover -s tests -v` | Contenedor `lambda-architecture-python-env`, Python `3.12.16` | 8 pruebas en `OK`, código `0` | `Ran 8 tests in 0.065s — OK` | `tests/test_doctor.py`, `docs/laboratorio_llm/PRUEBAS.md` | **PASA** |
| *(Comprobación CLI con servicios reales)* `docker exec lambda-architecture-python-env python tools/doctor.py` | Contenedor Python `3.12.16`, stack Docker activo (`query_api.py` detenido) | Python 3.12 `OK`, 10 módulos `OK`, Docker `SKIP`, Kafka/PG TCP `OK`, MLflow/Grafana HTTP `200`, FastAPI `WARN`, código `0` | `OK=22 \| WARN=2 \| FAIL=0 \| SKIP=1`, código `0` | `docs/laboratorio_llm/PRUEBAS.md` | **PASA** |
| *(Comprobación CLI — independencia CWD + JSON)* `docker exec -w /tmp lambda-architecture-python-env python /app/tools/doctor.py --json` | Contenedor Python `3.12.16` desde `/tmp` | Resuelve `project_root=/app`, JSON válido coincidente con resumen, código `0` | `DOCKER_JSON_OK /app {'OK': 22, 'WARN': 2, 'FAIL': 0, 'SKIP': 1} exit_code=0` | `docs/laboratorio_llm/PRUEBAS.md` | **PASA** |
| *(Comprobación CLI en anfitrión con Docker y red)* `python3 tools/doctor.py` | Anfitrión Linux Mint 21, Python `3.10.12`, Docker `29.10.1` | Docker CLI + daemon `OK`; detección de módulos faltantes en Python 3.10 y de FastAPI detenido en `:8000` | `OK=16 \| WARN=2 \| FAIL=8 \| SKIP=0`, código `1`; detectó `localhost:8000` abierto con `Connection reset by peer` (`FAIL`) | `docs/laboratorio_llm/PRUEBAS.md` | **PASA** |
| *(Integración previa — fase `1aeb489`)* `docker exec lambda-architecture-python-env python batch/train_model.py` | Contenedor Python `3.12.16` + MLflow `3.18.0` | Carga 650,000 muestras y registra `model_ecg` v1 | `Created version '1' of model 'model_ecg'` (`run_id: f6a94585439a4c0382511dd11d2290a9`) | `docs/laboratorio_llm/AVANCE_SABADO.md` | **PASA** |
| *(Integración en vivo con `query_api.py` encendido durante `doctor.py`)* `python3 tools/doctor.py` con FastAPI activo | Anfitrión / Contenedor | `service.serving_api` en `OK` con `HTTP 200` | No ejecutada en esta sesión (validada solo mediante doble de prueba HTTP `200` en `unittest`) | `docs/laboratorio_llm/PRUEBAS.md` | **NO PROBADO** |

> **Aclaración de alcance de pruebas:** Las pruebas unitarias de `tests/test_doctor.py` usan directorios temporales y dobles de prueba (`mock`) para validar lógica y detección de fallos sin tocar datos reales; la disponibilidad real de Docker, Kafka, PostgreSQL, MLflow y Grafana se comprobó por separado mediante las ejecuciones reales de `tools/doctor.py`.

### 5.3 Portabilidad y diferencias entre sistemas operativos

- **Problema reproducible:** En Linux Mint 21 (`Python 3.10.12` del sistema), el proyecto exigía comandos de Windows y Python 3.12 local (`py -3.12`), `requirements.txt` instalaba `pandas 3.1.0` rompiendo `wfdb==4.1.2` (`TypeError: unhashable type: 'ArrowStringArray'`), `MLflow 3.18.0` bloqueaba `http://mlflow:5000` con `403 Invalid Host header` y usaba `skops` por defecto, Grafana perdía datos sin volumen y presentaba desfase de 6 horas por `UTC` frente a `America/Mexico_City`, y `batch/mlflow.db` podía montarse erróneamente como directorio si no existía.
- **Causa confirmada o hipótesis:** Causas confirmadas por inspección de trazas, logs de contenedores y código fuente de `mlflow 3.18.0` y `wfdb 4.1.2` en `venv/lib/python3.12/site-packages/`.
- **Ajuste realizado:** Contenedor `python-env` (`python:3.12`) con `TZ=America/Mexico_City`, auto-creación `chmod 666` de `.env` y `batch/mlflow.db`, montaje `./batch:/batch`, volumen `./data/grafana:/var/lib/grafana` con `user: "0"`, `restart: unless-stopped` en ZooKeeper/Kafka, `pandas>=2.0.0,<3.0.0` en `requirements.txt`, `serialization_format="cloudpickle"` en `batch/train_model.py`, y diagnóstico portable `tools/doctor.py` sin dependencias externas.
- **Sistemas/entornos probados:** Linux Mint 21 (`x86_64`) y contenedor Docker Linux `python:3.12` (`3.12.16`). Windows y macOS: `NO PROBADO`.
- **Límite de la afirmación de compatibilidad:** Aunque `tools/doctor.py` usa `pathlib` y biblioteca estándar de Python con intención multiplataforma, su ejecución real solo está comprobada en Linux; no se afirma compatibilidad certificada en Windows ni macOS.

| Entorno probado | Versión | Comando/caso | Resultado | Evidencia |
|---|---|---|---|---|
| Linux Mint (anfitrión) | 21 (Kernel `5.15.0-204-generic`, `x86_64`, Python `3.10.12`) | `python3 -m unittest discover -s tests -v` y `python3 tools/doctor.py` | **PASA** | `docs/laboratorio_llm/PRUEBAS.md` |
| Contenedor Docker Linux (`python:3.12`) | Python `3.12.16` (`/app/venv`) | `unittest`, `python tools/doctor.py` y `doctor.py --json` desde `/tmp` | **PASA** | `docs/laboratorio_llm/PRUEBAS.md` |
| Windows / macOS | N/A | N/A | **NO PROBADO** | Entornos no disponibles durante la práctica |

## 6. Uso del agente de LLM

| Tarea solicitada | Qué contexto/instrucción le diste | Qué generó o modificó | Qué verificaste y qué corregiste |
|---|---|---|---|
| Contenerización Python 3.12 y depuración de ejecución | Se adjuntó captura del `README.md`, `docker-compose.yml` y errores observados al entrenar `batch/train_model.py`, levantar Kafka y configurar Grafana. | Agregó servicio `python-env`, ajustó `mlflow`, `requirements.txt` (`pandas<3.0.0`), `batch/train_model.py`, `restart: unless-stopped`, auto-creación `chmod 666` de `.env` y `batch/mlflow.db`, y persistencia de Grafana. | Se ejecutó el entrenamiento y el dashboard en Grafana; el nombre del contenedor se renombró a `lambda-architecture-python-env` y se actualizó `README.md`. |
| Acuerdos y vistas de arquitectura | Se pidió integrar `docs/laboratorio_llm/AGENTS.md` en la raíz, elaborar las tres vistas y documentar `AVANCE_SABADO.md`. | Creó `AGENTS.md`, `docs/laboratorio_llm/ARQUITECTURA.md` y completó `AVANCE_SABADO.md` y `CONTEXTO.md`. | Se verificó el historial Git y se pidió actualizar `ARQUITECTURA.md` a la versión final `6bebc9e`. |
| Selección y diseño de mejora acotada | Se solicitaron al menos 5 propuestas pertinentes respetando límites arquitectónicos; se eligió la **Propuesta 5 (`tools/doctor.py`)** y se confirmó el plan antes de editar código. | Presentó 6 propuestas y el plan con alcance e impacto por vista; tras confirmación, implementó `tools/doctor.py`, `tests/test_doctor.py`, `PROPUESTA.md` y `PRUEBAS.md`. | Al correr las pruebas dentro del contenedor se detectó fallo en `test_services_separate_tcp_open_from_app_health` por `os.environ["MLFLOW_URI"]`; se corrigió aislando `os.environ` y se compactó la salida multilínea de Grafana. |

- **Una sugerencia del agente que acepté:** Usar únicamente la biblioteca estándar de Python en `tools/doctor.py` y separar explícitamente la conectividad TCP (`tcp_reachable`) de la comprobación HTTP de aplicación (`app_check`), porque permite ejecutar el diagnóstico incluso en el anfitrión sin `venv` y demostró en vivo el falso positivo de puerto abierto en `:8000`.
- **Una sugerencia que adapté o rechacé:** Se adaptó el nombre inicial del contenedor propuesto por el agente (`lambda_python_env` → `lambda-architecture-python-env`) en `docker-compose.yml` para mantener consistencia con el prefijo del proyecto, y de las 6 propuestas planteadas se descartaron 5 para mantener el alcance acotado a `tools/doctor.py`.
- **Cómo comprobé que el agente trabajó sobre mi repositorio y versión:** Mediante lecturas reales de archivos del workspace, comandos `git status`, `git log` (`a2ca335` → `1aeb489` → `6bebc9e`), ejecución real de `unittest` y de `tools/doctor.py` tanto en el anfitrión como dentro del contenedor `lambda-architecture-python-env`.
- **Información que no se compartió con el agente:** No se compartieron credenciales de producción ni claves externas; el archivo `.env` local únicamente contenía los valores de plantilla de desarrollo (`tu_usuario_aqui` / `tu_password_aqui`) y `tools/doctor.py` fue diseñado y probado para no imprimir nunca valores de `.env`.

## 7. Reflexión individual

Responde con ejemplos de tu trabajo, no con frases generales:

1. ¿Qué entendiste sobre la arquitectura que no tenías claro antes? La separación entre vista lógica, vista estática y despliegue físico. Al construir las tres vistas entendí que un solo contenedor físico puede tener varios componentes lógicos independientes que corren en paralelo y que cada uno se comunica con Kafka, MLflow y PostgreSQL mediante procesos bien definidos.
2. ¿Qué decisión de diseño tomaste o defendiste personalmente? La portabilidad y persistencia de Docker. Decidí crear un contenedor para el entorno de Python 3.12, automatizar la creación de los archivos .env y batch/mlflow.db con permisos de escritura y persistir Grafana en el direcotrio ./data/grafana para evitar depender de una instalación manual de Python 3.12 en Linux y no volver a perder dashboards al reiniciar servicios. Ademas decidí implementar una aplicación de diagnóstico para comprobar que todos los componentes estén funcionando correctamente.
3. ¿Qué evidencia te permite decir que la mejora funciona o qué te impide afirmarlo todavía? La aplicación de diagnóstico cumple su objetivo porque pasaron sus ocho pruebas unitarias desde afuera de los contenedores y dentro de los mismos.
4. ¿Qué límite o riesgo arquitectónico revisarías en una siguiente iteración? Revisaría agregar endpoints /health/live y /health/ready en serving/query_api.py con connect_timeout y validación real de las tablas en PostgreSQL, para que tools/doctor.py (y cualquier monitor) puedan comprobar disponibilidad funcional real y no sólo que el puerto 5432 o 8000 estén abiertos.
5. ¿Qué harías distinto al trabajar con un agente la próxima vez? Probaría las pruebas unitarias y comandos desde el primer momento dentro del contenedor destino y no sólo en el anfitrión, ya que al correr tests/test_doctor.py en Docker descubrí que una prueba dependía de os.environ["MLFLOW_URI"].

## 8. Reproducción y archivos de entrega

Instrucciones comprobadas en Linux Mint 21 con Docker Compose para reproducir el diagnóstico y sus pruebas sin exponer secretos:

1. **Prerrequisitos:** Docker Engine + plugin `docker compose` (probado en `29.10.1` / `v2.10.2`), Python 3 en el anfitrión (probado en `3.10.12`) y los archivos clínicos `100.dat` y `100.hea` de MIT-BIH ubicados en `data/raw/`.
2. **Preparación de servicios y entorno Python 3.12:** desde la raíz del repositorio (`lambda-architecture/`), levantar el stack:
   ```bash
   docker compose up -d
   ```
   *(Esto crea automáticamente `.env` desde `.env.example` y `batch/mlflow.db` con permisos `666`, construye `/app/venv` con Python 3.12 e instala `requirements.txt`).*
3. **Ejecutar las pruebas unitarias y el diagnóstico:**
   - En el anfitrión (desde la raíz del repositorio):
     ```bash
     python3 -m unittest discover -s tests -v
     python3 tools/doctor.py
     ```
   - Dentro del contenedor Python 3.12 (desde cualquier directorio, por ejemplo `/tmp`):
     ```bash
     docker exec lambda-architecture-python-env python -m unittest discover -s tests -v
     docker exec -w /tmp lambda-architecture-python-env python /app/tools/doctor.py
     docker exec -w /tmp lambda-architecture-python-env python /app/tools/doctor.py --json
     ```
4. **Señal de resultado esperado:**
   - `unittest` reporta `Ran 8 tests ... OK`.
   - En el contenedor, `tools/doctor.py` resuelve `Raíz evaluada: /app`, reporta Python `3.12.x` y los 10 módulos en `OK`, MLflow y Grafana con `HTTP 200`, Kafka y PostgreSQL con puerto TCP abierto (`app_check="not_checked"`), y termina con `Código de salida=0` cuando no hay `FAIL`.
5. **Detener o limpiar el entorno:**
   ```bash
   docker compose down
   ```
   *(Las pruebas de `tests/test_doctor.py` usan directorios temporales que se limpian automáticamente y no modifican archivos del repositorio).*
6. **Límites no reproducidos aquí:** No se probó en Windows ni macOS, ni se validó con `serving/query_api.py` activo durante la corrida de `tools/doctor.py` (para comprobar también `GET http://localhost:8000/` en `OK`, iniciar primero `docker exec -d lambda-architecture-python-env python serving/query_api.py`).

### Lista de archivos enlazados

- [Herramienta de diagnóstico (`tools/doctor.py`)](../../tools/doctor.py)
- [Pruebas unitarias (`tests/test_doctor.py`)](../../tests/test_doctor.py)
- [Orquestación Docker (`docker-compose.yml`)](../../docker-compose.yml)
- [Dependencias (`requirements.txt`)](../../requirements.txt)
- [Entrenamiento del modelo (`batch/train_model.py`)](../../batch/train_model.py)
- [Propuesta y decisión](./PROPUESTA.md)
- [Pruebas y evidencias](./PRUEBAS.md)
- [Arquitectura final (3 vistas)](./ARQUITECTURA.md)
- [Avance del sábado](./AVANCE_SABADO.md)
- [Contexto del laboratorio](./CONTEXTO.md)
- Commit final de código: `6bebc9ec29ca6edfb25234a6cf6fb90e4914d4ba` (`6bebc9e`)

## 9. Lista de revisión antes de entregar

- 🗹 El reporte identifica el commit final y el entorno realmente usado.
- 🗹 La vista estática muestra responsabilidades y dependencias rastreables al código.
- 🗹 La vista física separa los nodos/entornos reales y no confunde componente con contenedor Docker.
- 🗹 La vista dinámica explica un escenario observable en tiempo de ejecución.
- 🗹 Las tres vistas describen la misma versión y usan nombres coherentes.
- 🗹 Cada caja y relación importante tiene evidencia o está marcada como pendiente/inferencia.
- 🗹 La mejora y sus exclusiones están delimitadas.
- 🗹 Los criterios de aceptación se relacionan con pruebas ejecutadas.
- 🗹 Los resultados no probados y las limitaciones se declaran claramente.
- 🗹 Los cambios previos del repositorio se conservaron y los cambios propios se identifican.
- 🗹 Revisé personalmente los diagramas, el diff, las pruebas y las conclusiones.
- 🗹 El reporte incluye mi análisis individual aunque la implementación sea compartida.
