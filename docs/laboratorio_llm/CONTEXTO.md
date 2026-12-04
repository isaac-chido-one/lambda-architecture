# Contexto del laboratorio Lambda

## Proyecto y entorno

| Dato | Valor confirmado |
|---|---|
| Repositorio, rama y commit evaluado | `https://github.com/jrruiz68/lambda-architecture.git` · Rama: `master` · Commit: `1aeb489` (fusión de `isaac-r-improvement` sobre `a2ca335`) |
| Cambios locales que debemos conservar | `README.md` (ajuste local previo en working tree), `tools/doctor.py`, `tests/test_doctor.py`, `docs/laboratorio_llm/PROPUESTA.md`, `docs/laboratorio_llm/PRUEBAS.md`, `docs/laboratorio_llm/IMRPOVEMENTS_PROPOSAL.md`, más los ajustes ya fusionados en `1aeb489` (`docker-compose.yml`, `requirements.txt`, `batch/train_model.py`, `.gitignore`, `AGENTS.md`) |
| SO y versión; arquitectura CPU | Linux Mint 21 (Vanessa) · Kernel `5.15.0-204-generic` · `x86_64` |
| Terminal y shell | `bash` en Linux |
| Python, intérprete y entorno virtual | Anfitrión: Python `3.10.12` (`/usr/bin/python3`) · Contenedor `lambda-architecture-python-env` (`python:3.12`): Python `3.12.16` (`/app/venv/bin/python`) |
| Docker/Compose, WSL o VM | Docker `29.10.1` (`c48360f`) y Docker Compose `v2.10.2` en el host Linux |
| Capacidad del agente | Lectura, edición/escritura de archivos y ejecución en terminal y Docker comprobadas |

## Estado actual

- **Funciona:**
  - Stack Docker Compose completo (`zookeeper`, `kafka`, `postgres`, `mlflow`, `grafana`, `python-env`).
  - Herramienta de diagnóstico de solo lectura `tools/doctor.py` (salida legible y `--json`) validada en anfitrión y dentro de `lambda-architecture-python-env`.
  - Suite de 8 pruebas unitarias en `tests/test_doctor.py` pasando en ambos intérpretes (`3.10.12` y `3.12.16`).
- **Ajustes realizados:** Implementación de la Propuesta 5 (`tools/doctor.py` y `tests/test_doctor.py`) documentada en [PROPUESTA.md](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/docs/laboratorio_llm/PROPUESTA.md) y [PRUEBAS.md](file:///home/isaac/Documentos/Universidad/Semestre6/ArquitecturaDeSoftware/lambda-architecture/docs/laboratorio_llm/PRUEBAS.md).
- **Pruebas ejecutadas:** `python3 -m unittest discover -s tests -v` (8/8 OK), `docker exec lambda-architecture-python-env python -m unittest discover -s tests -v` (8/8 OK), `python3 tools/doctor.py` (anfitrión) y `docker exec -w /tmp lambda-architecture-python-env python /app/tools/doctor.py --json` (`OK=22, WARN=2, FAIL=0, SKIP=1`, exit `0`).
- **Efectos en las vistas:** Vista estática incorpora los módulos auxiliares `tools/doctor.py` y `tests/test_doctor.py` sin alterar responsabilidades ni contratos del pipeline Lambda; vistas física y dinámica sin cambios en despliegue ni flujo de datos.
- **Decisión de mejora:** Propuesta 5 — Script de diagnóstico ejecutable del entorno (`tools/doctor.py`), confirmada por el usuario.
- **Pendientes o límites:** Solo probado en Linux Mint 21 y contenedor Linux `python:3.12` (no probado en Windows/macOS). Falta completar `docs/laboratorio_llm/REPORTE_INDIVIDUAL.md` y revisar/confirmar el diff antes de hacer commit.

## Comandos confirmados

| Acción | Directorio y terminal | Comando | Resultado |
|---|---|---|---|
| Pruebas unitarias (anfitrión) | Raíz del repositorio (`bash`) | `python3 -m unittest discover -s tests -v` | `Ran 8 tests in 2.826s — OK` |
| Pruebas unitarias (contenedor Python 3.12) | Raíz del repositorio (`bash`) | `docker exec lambda-architecture-python-env python -m unittest discover -s tests -v` | `Ran 8 tests in 0.065s — OK` |
| Diagnóstico completo (contenedor) | Raíz del repositorio (`bash`) | `docker exec lambda-architecture-python-env python tools/doctor.py` | `OK=22 \| WARN=2 \| FAIL=0 \| SKIP=1`, código `0` |
| Diagnóstico JSON desde otra carpeta | Raíz del repositorio (`bash`) | `docker exec -w /tmp lambda-architecture-python-env python /app/tools/doctor.py --json` | JSON válido, `project_root=/app`, código `0` |
| Diagnóstico desde anfitrión | Raíz del repositorio (`bash`) | `python3 tools/doctor.py` | Verifica Docker CLI/daemon y servicios en `localhost`; detectó `:8000` abierto sin FastAPI activo (`Connection reset by peer` → `FAIL`) |

## Continuación

**Siguiente tarea:** Revisar `git status` / `git diff`, completar `docs/laboratorio_llm/REPORTE_INDIVIDUAL.md` con los datos personales y el cierre final de la práctica, y crear el commit correspondiente cuando el equipo lo confirme.  
**Resultado esperado:** Entrega completa con código, pruebas y reporte individual coherentes.  
**Última actualización:** 3 de diciembre de 2026.
