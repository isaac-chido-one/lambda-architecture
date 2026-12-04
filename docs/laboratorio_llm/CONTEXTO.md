# Contexto del laboratorio Lambda

## Proyecto y entorno

| Dato | Valor confirmado |
|---|---|
| Repositorio, rama y commit evaluado | `https://github.com/jrruiz68/lambda-architecture.git` · Rama: `isaac-r-improvement` · Commit base: `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` |
| Cambios locales que debemos conservar | `docker-compose.yml` (contenedor `python-env` con Python 3.12, auto-creación de `.env` y `batch/mlflow.db` con `chmod 666`, compatibilidad con MLflow 3.18, `restart: unless-stopped` en Kafka/ZooKeeper, `TZ=America/Mexico_City`, persistencia de Grafana en `./data/grafana`), `requirements.txt` (`pandas>=2.0.0,<3.0.0`), `batch/train_model.py` (`serialization_format="cloudpickle"`), `.gitignore` (`data/grafana/`), `AGENTS.md` |
| SO y versión; arquitectura CPU | Linux Mint 21 (Vanessa) · Kernel `5.15.0-204-generic` · `x86_64` |
| Terminal y shell | `bash` en Linux |
| Python, intérprete y entorno virtual | En contenedor `lambda-architecture-python-env` (`python:3.12`): `/app/venv/bin/python` (Python 3.12 con `venv` auto-creado) |
| Docker/Compose, WSL o VM | Docker `29.10.0` (build `fdd4b8e`) y `docker compose` en el host Linux |
| Capacidad del agente | Lectura, edición/escritura de archivos y ejecución de comandos en terminal y Docker comprobadas |

## Estado actual

- **Funciona:** Infraestructura completa en Docker Compose (`zookeeper`, `kafka`, `postgres`, `mlflow`, `grafana`, `init-kafka`, `python-env`), entrenamiento y registro de `model_ecg` v1 en MLflow (`batch/train_model.py`), ingesta de telemetría a Kafka, Data Lake, detección en Speed Layer, agregación en Batch Layer, API FastAPI (`/unified/PACIENTE-100`) y dashboard persistente `Medical_IOT` en Grafana.
- **Ajustes realizados:** Documentados en [AVANCE_SABADO.md](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/docs/laboratorio_llm/AVANCE_SABADO.md) y [ARQUITECTURA.md](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/docs/laboratorio_llm/ARQUITECTURA.md).
- **Pruebas ejecutadas:** Entrenamiento de modelo en contenedor (`python batch/train_model.py`), verificación de tablas `cardiac_anomalies` y `vitals_daily_batch` en PostgreSQL, reinicio de Kafka y creación/persistencia del dashboard en Grafana vía API HTTP.
- **Efectos en las vistas:** Vista estática y dinámica mantienen sus contratos y responsabilidades; la vista física incorpora el contenedor `python-env` (`lambda-architecture-python-env`) y el volumen persistente `./data/grafana`.
- **Decisión de mejora:** Mejoras de portabilidad, contenerización de Python 3.12, inicialización automática de archivos (`.env`, `batch/mlflow.db`), compatibilidad con MLflow 3.18 / Pandas 2.x y persistencia de Grafana.
- **Pendientes o límites:** Completar nombre y grupo del estudiante en `AVANCE_SABADO.md` y `REPORTE_INDIVIDUAL.md`.

## Comandos confirmados

| Acción | Directorio y terminal | Comando | Resultado |
|---|---|---|---|
| Levantar stack completo | Raíz del repositorio (`bash`) | `docker compose up -d` | Levanta los 7 servicios, crea `.env`, `batch/mlflow.db` y `/app/venv` |
| Entrenar modelo IsolationForest | Raíz del repositorio (`bash`) | `docker exec -it lambda-architecture-python-env python batch/train_model.py` | Entrena con 6,500 ventanas y registra `model_ecg` v1 en MLflow |
| Ejecutar componentes Lambda | Raíz del repositorio (`bash`) | `docker exec -it lambda-architecture-python-env python <script>` | Ejecuta `serving/query_api.py`, `data_sources/sensor_simulador.py`, `streaming/raw_to_datalake.py`, `streaming/anomaly_detector.py` y `batch/scheduler.py` |

## Continuación

**Siguiente tarea:** Revisar `docs/laboratorio_llm/AVANCE_SABADO.md`, completar los datos personales de identificación (Nombre y Grupo) y, si se desea para la entrega final, generar `PORTABILIDAD.md`, `PRUEBAS.md` y `REPORTE_INDIVIDUAL.md`.  
**Resultado esperado:** `AVANCE_SABADO.md` listo para revisión/entrega.  
**Última actualización:** 20 de noviembre de 2026.
