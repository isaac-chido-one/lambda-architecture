#!/usr/bin/env python3
"""Herramienta de diagnóstico de solo lectura para Medical IoT (Arquitectura Lambda).

Comprueba prerrequisitos del entorno, archivos del proyecto, módulos de Python,
disponibilidad de Docker/Compose y estado de conectividad/salud de los servicios
usando únicamente la biblioteca estándar de Python.

No instala dependencias, no modifica archivos ni imprime secretos de `.env`.

Códigos de salida:
    0: Sin fallos críticos (`FAIL`). Puede incluir advertencias (`WARN`) o `SKIP`.
    1: Al menos una comprobación resultó en `FAIL`.
    2: Error de argumentos en la línea de comandos.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass, field
import importlib.metadata
import importlib.util
import json
import os
from pathlib import Path
import platform
import shutil
import socket
import subprocess
import sys
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

EXPECTED_PYTHON_MAJOR_MINOR = (3, 12)

# Mapeo explícito: (nombre_paquete_pip, nombre_importacion, nota_compatibilidad)
REQUIRED_MODULES: list[tuple[str, str, str | None]] = [
    ("kafka-python-ng", "kafka", "Usar kafka-python-ng (no kafka-python) en Python 3.12."),
    ("pandas", "pandas", "Requiere pandas >=2.0.0,<3.0.0 por compatibilidad con wfdb==4.1.2."),
    ("numpy", "numpy", None),
    ("scikit-learn", "sklearn", None),
    ("mlflow", "mlflow", None),
    ("psycopg2-binary", "psycopg2", None),
    ("wfdb", "wfdb", None),
    ("fastapi", "fastapi", None),
    ("uvicorn", "uvicorn", None),
    ("python-dotenv", "dotenv", None),
]

EXPECTED_ENV_KEYS: tuple[str, ...] = (
    "DB_HOST",
    "DB_PORT",
    "DB_NAME",
    "DB_USER",
    "DB_PASSWORD",
    "KAFKA_BROKER",
    "KAFKA_TOPIC_RAW",
    "MLFLOW_URI",
)

PLACEHOLDER_VALUES: frozenset[str] = frozenset(
    {
        "",
        "tu_usuario_aqui",
        "tu_password_aqui",
        "changeme",
        "your_user",
        "your_password",
    }
)

NON_SECRET_ENV_KEYS: frozenset[str] = frozenset(
    {
        "DB_HOST",
        "DB_PORT",
        "KAFKA_BROKER",
        "MLFLOW_URI",
        "GRAFANA_URI",
        "API_URI",
    }
)

EXIT_CODES_DOC: dict[str, str] = {
    "0": "Sin fallos críticos (todas las comprobaciones están en OK, WARN o SKIP).",
    "1": "Se detectó al menos un fallo crítico (FAIL).",
    "2": "Argumentos de línea de comandos inválidos.",
}


@dataclass
class CheckResult:
    """Resultado estructurado de una comprobación individual."""

    id: str
    category: str
    name: str
    status: str  # OK | WARN | FAIL | SKIP
    summary: str
    action: str | None = None
    details: dict[str, Any] = field(default_factory=dict)


def default_project_root() -> Path:
    """Resuelve la raíz del proyecto a partir de la ubicación de este script."""
    return Path(__file__).resolve().parent.parent


def is_running_in_container() -> bool:
    """Detecta de forma simple si el proceso corre dentro de un contenedor Docker."""
    return Path("/.dockerenv").exists()


def parse_env_metadata(env_path: Path) -> dict[str, Any]:
    """Inspecciona claves y placeholders de `.env` sin exponer valores secretos.

    Solo extrae valores de endpoints no secretos (`NON_SECRET_ENV_KEYS`).
    """
    present_keys: list[str] = []
    placeholder_keys: list[str] = []
    endpoints: dict[str, str] = {}

    content = env_path.read_text(encoding="utf-8", errors="replace")
    for raw_line in content.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, raw_value = line.split("=", 1)
        key = key.strip()
        value = raw_value.strip().strip('"').strip("'")
        if not key:
            continue
        present_keys.append(key)
        if value.lower() in PLACEHOLDER_VALUES:
            placeholder_keys.append(key)
        if key in NON_SECRET_ENV_KEYS and value:
            endpoints[key] = value

    return {
        "present_keys": sorted(set(present_keys)),
        "missing_keys": [k for k in EXPECTED_ENV_KEYS if k not in set(present_keys)],
        "placeholder_keys": sorted(set(placeholder_keys)),
        "endpoints": endpoints,
    }


def check_environment() -> list[CheckResult]:
    """Comprueba sistema operativo, arquitectura CPU e intérprete Python."""
    results: list[CheckResult] = []
    os_name = platform.system()
    os_release = platform.release()
    arch = platform.machine()
    in_container = is_running_in_container()

    results.append(
        CheckResult(
            id="env.system",
            category="entorno",
            name="Sistema operativo y arquitectura",
            status="OK",
            summary=f"{os_name} {os_release} ({arch})"
            + (" [dentro de contenedor]" if in_container else " [anfitrión]"),
            details={
                "system": os_name,
                "release": os_release,
                "machine": arch,
                "in_container": in_container,
            },
        )
    )

    py_ver = sys.version_info
    py_str = f"{py_ver.major}.{py_ver.minor}.{py_ver.micro}"
    in_venv = sys.prefix != getattr(sys, "base_prefix", sys.prefix)
    is_py312 = (py_ver.major, py_ver.minor) == EXPECTED_PYTHON_MAJOR_MINOR

    if is_py312:
        status = "OK"
        summary = f"Python {py_str} ({sys.executable})" + (" [venv activo]" if in_venv else "")
        action = None
    else:
        status = "WARN"
        summary = (
            f"Python {py_str} detectado ({sys.executable}); el proyecto requiere Python 3.12 "
            "para compatibilidad binaria de wfdb/numpy."
        )
        action = (
            "Ejecuta las pruebas y scripts con Python 3.12 o dentro del contenedor "
            "`docker exec -it lambda-architecture-python-env python ...`."
        )

    results.append(
        CheckResult(
            id="env.python",
            category="entorno",
            name="Intérprete de Python",
            status=status,
            summary=summary,
            action=action,
            details={
                "version": py_str,
                "executable": sys.executable,
                "in_virtualenv": in_venv,
                "matches_required_3_12": is_py312,
            },
        )
    )
    return results


def check_project_files(project_root: Path) -> tuple[list[CheckResult], dict[str, str]]:
    """Comprueba archivos de configuración y datos requeridos relativos a `project_root`."""
    results: list[CheckResult] = []
    env_endpoints: dict[str, str] = {}

    required_files = [
        ("file.docker_compose", "docker-compose.yml", "Archivo de orquestación Docker Compose"),
        ("file.requirements", "requirements.txt", "Manifiesto de dependencias Python"),
        ("file.mitbih_dat", "data/raw/100.dat", "Señal clínica MIT-BIH (100.dat)"),
        ("file.mitbih_hea", "data/raw/100.hea", "Encabezado clínico MIT-BIH (100.hea)"),
    ]

    for check_id, rel_path, label in required_files:
        full_path = project_root / rel_path
        if full_path.is_file() and full_path.stat().st_size > 0:
            results.append(
                CheckResult(
                    id=check_id,
                    category="archivos",
                    name=label,
                    status="OK",
                    summary=f"Presente: {rel_path} ({full_path.stat().st_size} bytes)",
                    details={"path": rel_path, "size_bytes": full_path.stat().st_size},
                )
            )
        elif full_path.is_file():
            results.append(
                CheckResult(
                    id=check_id,
                    category="archivos",
                    name=label,
                    status="FAIL",
                    summary=f"Archivo vacío: {rel_path}",
                    action=f"Verifica o restaura el contenido de `{rel_path}`.",
                    details={"path": rel_path, "size_bytes": 0},
                )
            )
        else:
            action = (
                "Descarga `100.dat` y `100.hea` de MIT-BIH Arrhythmia Database y colócalos en `data/raw/`."
                if rel_path.startswith("data/raw/")
                else f"Asegúrate de apuntar a la raíz del repositorio donde existe `{rel_path}`."
            )
            results.append(
                CheckResult(
                    id=check_id,
                    category="archivos",
                    name=label,
                    status="FAIL",
                    summary=f"No encontrado: {rel_path}",
                    action=action,
                    details={"path": rel_path, "exists": False},
                )
            )

    # Validación de `.env` sin imprimir secretos
    env_path = project_root / ".env"
    if not env_path.is_file():
        results.append(
            CheckResult(
                id="file.env",
                category="archivos",
                name="Archivo de variables de entorno (.env)",
                status="FAIL",
                summary="No existe `.env` en la raíz del proyecto.",
                action="Copia `.env.example` a `.env` o levanta los contenedores con `docker compose up -d`.",
                details={"path": ".env", "exists": False},
            )
        )
    else:
        meta = parse_env_metadata(env_path)
        env_endpoints = meta["endpoints"]
        missing_keys = meta["missing_keys"]
        placeholder_keys = meta["placeholder_keys"]

        if missing_keys:
            results.append(
                CheckResult(
                    id="file.env",
                    category="archivos",
                    name="Archivo de variables de entorno (.env)",
                    status="WARN",
                    summary=f"`.env` existe pero faltan claves esperadas: {', '.join(missing_keys)}.",
                    action="Completa las claves faltantes en `.env` tomando `.env.example` como referencia.",
                    details={
                        "path": ".env",
                        "present_key_count": len(meta["present_keys"]),
                        "missing_keys": missing_keys,
                        "placeholder_keys": placeholder_keys,
                    },
                )
            )
        elif placeholder_keys:
            results.append(
                CheckResult(
                    id="file.env",
                    category="archivos",
                    name="Archivo de variables de entorno (.env)",
                    status="WARN",
                    summary=(
                        "`.env` existe con valores de plantilla sin personalizar en: "
                        f"{', '.join(placeholder_keys)} (en el contenedor python-env se sobrescriben por environment)."
                    ),
                    action="Si ejecutas scripts directo en el anfitrión, actualiza esas claves en `.env` (no se imprimen valores).",
                    details={
                        "path": ".env",
                        "present_key_count": len(meta["present_keys"]),
                        "missing_keys": [],
                        "placeholder_keys": placeholder_keys,
                    },
                )
            )
        else:
            results.append(
                CheckResult(
                    id="file.env",
                    category="archivos",
                    name="Archivo de variables de entorno (.env)",
                    status="OK",
                    summary=f"`.env` presente con {len(meta['present_keys'])} claves configuradas (valores omitidos por seguridad).",
                    details={
                        "path": ".env",
                        "present_key_count": len(meta["present_keys"]),
                        "missing_keys": [],
                        "placeholder_keys": [],
                    },
                )
            )

    # Validación de `batch/mlflow.db` (debe ser archivo regular, no directorio)
    mlflow_db = project_root / "batch" / "mlflow.db"
    if mlflow_db.is_dir():
        results.append(
            CheckResult(
                id="file.mlflow_db",
                category="archivos",
                name="Base de datos SQLite de MLflow (batch/mlflow.db)",
                status="FAIL",
                summary="`batch/mlflow.db` es un directorio en lugar de un archivo regular (error típico de montaje Docker).",
                action="Elimina el directorio vacío `batch/mlflow.db` y crea un archivo vacío o ejecuta `docker compose up -d`.",
                details={"path": "batch/mlflow.db", "is_dir": True, "is_file": False},
            )
        )
    elif mlflow_db.is_file():
        results.append(
            CheckResult(
                id="file.mlflow_db",
                category="archivos",
                name="Base de datos SQLite de MLflow (batch/mlflow.db)",
                status="OK",
                summary=f"Archivo regular presente ({mlflow_db.stat().st_size} bytes).",
                details={
                    "path": "batch/mlflow.db",
                    "is_file": True,
                    "size_bytes": mlflow_db.stat().st_size,
                },
            )
        )
    else:
        results.append(
            CheckResult(
                id="file.mlflow_db",
                category="archivos",
                name="Base de datos SQLite de MLflow (batch/mlflow.db)",
                status="WARN",
                summary="`batch/mlflow.db` no existe todavía.",
                action="Se creará automáticamente al ejecutar `docker compose up -d` (o crea un archivo vacío manualmente).",
                details={"path": "batch/mlflow.db", "exists": False},
            )
        )

    # Directorio de artefactos MLflow
    mlruns_dir = project_root / "batch" / "mlruns"
    if mlruns_dir.is_dir():
        results.append(
            CheckResult(
                id="file.mlruns_dir",
                category="archivos",
                name="Directorio de artefactos MLflow (batch/mlruns)",
                status="OK",
                summary="Directorio presente: batch/mlruns.",
                details={"path": "batch/mlruns", "exists": True},
            )
        )
    else:
        results.append(
            CheckResult(
                id="file.mlruns_dir",
                category="archivos",
                name="Directorio de artefactos MLflow (batch/mlruns)",
                status="WARN",
                summary="Directorio `batch/mlruns` aún no existe.",
                action="Se creará al iniciar MLflow con `docker compose up -d`.",
                details={"path": "batch/mlruns", "exists": False},
            )
        )

    return results, env_endpoints


def _get_package_version(pip_name: str, import_name: str) -> str | None:
    """Obtiene la versión instalada por nombre de paquete pip o módulo."""
    for candidate in (pip_name, import_name):
        try:
            return importlib.metadata.version(candidate)
        except importlib.metadata.PackageNotFoundError:
            continue
    return None


def _parse_major_version(version_str: str | None) -> int | None:
    if not version_str:
        return None
    head = version_str.split(".", 1)[0]
    digits = "".join(ch for ch in head if ch.isdigit())
    return int(digits) if digits else None


def check_python_modules() -> list[CheckResult]:
    """Comprueba disponibilidad de módulos importados por el proyecto."""
    results: list[CheckResult] = []
    for pip_name, import_name, note in REQUIRED_MODULES:
        spec = importlib.util.find_spec(import_name)
        version = _get_package_version(pip_name, import_name)

        if spec is None:
            results.append(
                CheckResult(
                    id=f"module.{import_name}",
                    category="modulos",
                    name=f"Módulo `{import_name}` (paquete `{pip_name}`)",
                    status="FAIL",
                    summary=f"No se encontró el módulo importable `{import_name}` en este intérprete.",
                    action=(
                        "Activa el entorno virtual Python 3.12 (`pip install -r requirements.txt`) "
                        "o ejecuta `doctor.py` dentro de `lambda-architecture-python-env`."
                    ),
                    details={
                        "pip_package": pip_name,
                        "import_name": import_name,
                        "available": False,
                        "version": version,
                    },
                )
            )
            continue

        # Regla específica comprobada: pandas >= 3.0 rompe wfdb==4.1.2
        if import_name == "pandas":
            major = _parse_major_version(version)
            if major is not None and major >= 3:
                results.append(
                    CheckResult(
                        id=f"module.{import_name}",
                        category="modulos",
                        name=f"Módulo `{import_name}` (paquete `{pip_name}`)",
                        status="FAIL",
                        summary=(
                            f"Versión incompatible detectada: pandas {version} "
                            "(rompe `wfdb==4.1.2` con TypeError en ArrowStringArray)."
                        ),
                        action="Instala `pandas>=2.0.0,<3.0.0` según `requirements.txt`.",
                        details={
                            "pip_package": pip_name,
                            "import_name": import_name,
                            "available": True,
                            "version": version,
                        },
                    )
                )
                continue

        # Regla específica: detectar si kafka proviene de kafka-python en lugar de kafka-python-ng
        if import_name == "kafka" and version is None:
            legacy_version = _get_package_version("kafka-python", "kafka-python")
            if legacy_version is not None:
                results.append(
                    CheckResult(
                        id=f"module.{import_name}",
                        category="modulos",
                        name=f"Módulo `{import_name}` (paquete `{pip_name}`)",
                        status="WARN",
                        summary=(
                            f"El módulo `kafka` existe, pero corresponde a `kafka-python` ({legacy_version}) "
                            "en lugar de `kafka-python-ng`."
                        ),
                        action="Reemplaza `kafka-python` por `kafka-python-ng==2.2.2` para Python 3.12.",
                        details={
                            "pip_package": pip_name,
                            "import_name": import_name,
                            "available": True,
                            "version": legacy_version,
                        },
                    )
                )
                continue

        version_text = f"v{version}" if version else "versión no detectada"
        results.append(
            CheckResult(
                id=f"module.{import_name}",
                category="modulos",
                name=f"Módulo `{import_name}` (paquete `{pip_name}`)",
                status="OK",
                summary=f"Disponible ({version_text}).",
                details={
                    "pip_package": pip_name,
                    "import_name": import_name,
                    "available": True,
                    "version": version,
                    "note": note,
                },
            )
        )

    return results


def _run_cmd(cmd: list[str], timeout: float) -> tuple[int | None, str, str]:
    """Ejecuta un comando con timeout acotado y devuelve (returncode, stdout, stderr)."""
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        return proc.returncode, proc.stdout.strip(), proc.stderr.strip()
    except subprocess.TimeoutExpired:
        return None, "", f"Tiempo de espera agotado ({timeout:.1f}s)"
    except OSError as exc:
        return None, "", str(exc)


def check_docker(timeout: float) -> list[CheckResult]:
    """Comprueba disponibilidad de Docker CLI, Compose y acceso al daemon."""
    results: list[CheckResult] = []
    in_container = is_running_in_container()
    docker_bin = shutil.which("docker")

    if docker_bin is None:
        if in_container:
            results.append(
                CheckResult(
                    id="docker.cli",
                    category="docker",
                    name="Docker y Docker Compose",
                    status="SKIP",
                    summary="Ejecutando dentro de un contenedor; el CLI de Docker del anfitrión no está disponible aquí.",
                    action="Ejecuta `python3 tools/doctor.py` desde el anfitrión para auditar Docker y Compose.",
                    details={"installed": False, "in_container": True},
                )
            )
        else:
            results.append(
                CheckResult(
                    id="docker.cli",
                    category="docker",
                    name="Docker y Docker Compose",
                    status="FAIL",
                    summary="Docker no está instalado o no se encuentra en `PATH`.",
                    action="Instala Docker Engine / Docker Desktop con el plugin `docker compose`.",
                    details={"installed": False, "in_container": False},
                )
            )
        return results

    rc_ver, out_ver, err_ver = _run_cmd([docker_bin, "--version"], timeout)
    rc_comp, out_comp, err_comp = _run_cmd([docker_bin, "compose", "version"], timeout)
    compose_ok = rc_comp == 0
    compose_info = out_comp if compose_ok else (err_comp or "No disponible")

    results.append(
        CheckResult(
            id="docker.cli",
            category="docker",
            name="Docker CLI y Compose",
            status="OK" if (rc_ver == 0 and compose_ok) else "WARN",
            summary=(
                f"{out_ver or 'docker detectado'} | {compose_info}"
                if rc_ver == 0
                else f"No se pudo obtener versión de Docker: {err_ver}"
            ),
            action=None if compose_ok else "Verifica la instalación del plugin `docker compose`.",
            details={
                "installed": True,
                "binary": docker_bin,
                "docker_version": out_ver or None,
                "compose_available": compose_ok,
                "compose_version": out_comp if compose_ok else None,
            },
        )
    )

    rc_info, _, err_info = _run_cmd([docker_bin, "info", "--format", "{{.ServerVersion}}"], timeout)
    if rc_info == 0:
        results.append(
            CheckResult(
                id="docker.daemon",
                category="docker",
                name="Acceso al daemon de Docker",
                status="OK",
                summary="Daemon de Docker accesible y respondiendo.",
                details={"daemon_reachable": True},
            )
        )
    else:
        reason = err_info.splitlines()[0] if err_info else "sin respuesta"
        results.append(
            CheckResult(
                id="docker.daemon",
                category="docker",
                name="Acceso al daemon de Docker",
                status="WARN",
                summary=f"Docker está instalado, pero no se pudo consultar el daemon ({reason}).",
                action="Comprueba que el servicio Docker esté encendido y que tu usuario/entorno tenga acceso al socket.",
                details={"daemon_reachable": False, "error": reason},
            )
        )

    return results


def _check_tcp_port(host: str, port: int, timeout: float) -> tuple[bool, str | None]:
    """Comprueba únicamente si un puerto TCP acepta conexiones."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True, None
    except OSError as exc:
        return False, str(exc)


def _check_http_endpoint(url: str, timeout: float) -> tuple[bool, int | None, str]:
    """Realiza una petición HTTP GET acotada y devuelve (ok, status_code, detalle)."""
    req = urllib.request.Request(url, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status_code = getattr(resp, "status", resp.getcode())
            body_preview = " ".join(resp.read(200).decode("utf-8", errors="replace").split())
            ok = 200 <= status_code < 400
            return ok, status_code, f"HTTP {status_code}" + (f" ({body_preview[:60]})" if body_preview else "")
    except urllib.error.HTTPError as exc:
        return False, exc.code, f"HTTP {exc.code} {exc.reason}"
    except OSError as exc:
        return False, None, str(exc)


def _parse_host_port(raw_endpoint: str, default_host: str, default_port: int) -> tuple[str, int]:
    """Extrae `(host, port)` de cadenas `host:port` o URLs `http://host:port`."""
    if "://" in raw_endpoint:
        parsed = urllib.parse.urlparse(raw_endpoint)
        host = parsed.hostname or default_host
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        return host, port
    if ":" in raw_endpoint:
        host_part, port_part = raw_endpoint.rsplit(":", 1)
        try:
            return host_part or default_host, int(port_part)
        except ValueError:
            return default_host, default_port
    return raw_endpoint or default_host, default_port


def _resolve_service_targets(env_endpoints: dict[str, str]) -> dict[str, dict[str, Any]]:
    """Determina endpoints objetivo priorizando variables de entorno activas, luego `.env` y defaults."""
    in_container = is_running_in_container()

    def get_val(key: str, default: str) -> str:
        return os.environ.get(key) or env_endpoints.get(key) or default

    kafka_raw = get_val("KAFKA_BROKER", "kafka:29092" if in_container else "localhost:9092")
    kafka_host, kafka_port = _parse_host_port(kafka_raw, "localhost", 9092)

    db_host = get_val("DB_HOST", "postgres" if in_container else "localhost")
    db_port_raw = get_val("DB_PORT", "5432")
    try:
        db_port = int(db_port_raw)
    except ValueError:
        db_port = 5432

    mlflow_url = get_val("MLFLOW_URI", "http://mlflow:5000" if in_container else "http://localhost:5001").rstrip("/")
    mlflow_host, mlflow_port = _parse_host_port(mlflow_url, "localhost", 5001)

    grafana_url = get_val("GRAFANA_URI", "http://grafana:3000" if in_container else "http://localhost:3000").rstrip("/")
    grafana_host, grafana_port = _parse_host_port(grafana_url, "localhost", 3000)

    api_url = get_val("API_URI", "http://localhost:8000").rstrip("/")
    api_host, api_port = _parse_host_port(api_url, "localhost", 8000)

    return {
        "kafka": {"host": kafka_host, "port": kafka_port, "http_url": None},
        "postgres": {"host": db_host, "port": db_port, "http_url": None},
        "mlflow": {"host": mlflow_host, "port": mlflow_port, "http_url": f"{mlflow_url}/health"},
        "grafana": {"host": grafana_host, "port": grafana_port, "http_url": f"{grafana_url}/api/health"},
        "serving_api": {"host": api_host, "port": api_port, "http_url": f"{api_url}/"},
    }


def check_services(
    env_endpoints: dict[str, str],
    timeout: float,
    require_services: bool = False,
) -> list[CheckResult]:
    """Comprueba puertos TCP y, cuando aplica, respuesta HTTP de aplicación."""
    results: list[CheckResult] = []
    targets = _resolve_service_targets(env_endpoints)
    offline_status = "FAIL" if require_services else "WARN"

    service_labels = {
        "kafka": ("Apache Kafka", "Levanta Kafka con `docker compose up -d` y espera ~30s."),
        "postgres": ("PostgreSQL", "Levanta PostgreSQL con `docker compose up -d`."),
        "mlflow": ("MLflow Tracking Server", "Levanta MLflow con `docker compose up -d`."),
        "grafana": ("Grafana", "Levanta Grafana con `docker compose up -d`."),
        "serving_api": (
            "Serving Layer (FastAPI)",
            "Inicia la API con `docker exec -d lambda-architecture-python-env python serving/query_api.py`.",
        ),
    }

    for key, cfg in targets.items():
        name, start_hint = service_labels[key]
        host = cfg["host"]
        port = cfg["port"]
        http_url = cfg["http_url"]

        tcp_ok, tcp_err = _check_tcp_port(host, port, timeout)

        if not tcp_ok:
            results.append(
                CheckResult(
                    id=f"service.{key}",
                    category="servicios",
                    name=name,
                    status=offline_status,
                    summary=f"Puerto {host}:{port} inaccesible ({tcp_err}); respuesta de aplicación no comprobada.",
                    action=start_hint,
                    details={
                        "host": host,
                        "port": port,
                        "tcp_reachable": False,
                        "app_check": "not_checked",
                        "app_detail": "No ejecutado porque el puerto TCP no respondió.",
                    },
                )
            )
            continue

        if http_url is None:
            results.append(
                CheckResult(
                    id=f"service.{key}",
                    category="servicios",
                    name=name,
                    status="OK",
                    summary=(
                        f"Puerto TCP {host}:{port} abierto. "
                        "Respuesta interna de aplicación NO comprobada (puerto abierto no equivale a salud)."
                    ),
                    details={
                        "host": host,
                        "port": port,
                        "tcp_reachable": True,
                        "app_check": "not_checked",
                        "app_detail": (
                            "Solo conectividad TCP; sin cliente de protocolo en stdlib no se validan "
                            "tópicos/autenticación/tablas."
                        ),
                    },
                )
            )
            continue

        app_ok, http_status, app_detail = _check_http_endpoint(http_url, timeout)
        if app_ok:
            results.append(
                CheckResult(
                    id=f"service.{key}",
                    category="servicios",
                    name=name,
                    status="OK",
                    summary=f"Puerto TCP {host}:{port} abierto y aplicación respondió correctamente ({app_detail}).",
                    details={
                        "host": host,
                        "port": port,
                        "tcp_reachable": True,
                        "app_check": "ok",
                        "http_url": http_url,
                        "http_status": http_status,
                        "app_detail": app_detail,
                    },
                )
            )
        else:
            results.append(
                CheckResult(
                    id=f"service.{key}",
                    category="servicios",
                    name=name,
                    status="FAIL",
                    summary=f"Puerto TCP {host}:{port} abierto, pero la comprobación HTTP en {http_url} falló ({app_detail}).",
                    action=f"Revisa los logs del servicio `{key}` y su configuración de host/red.",
                    details={
                        "host": host,
                        "port": port,
                        "tcp_reachable": True,
                        "app_check": "error",
                        "http_url": http_url,
                        "http_status": http_status,
                        "app_detail": app_detail,
                    },
                )
            )

    return results


def build_report(
    project_root: Path,
    timeout: float = 2.0,
    require_services: bool = False,
    skip_services: bool = False,
) -> dict[str, Any]:
    """Ejecuta todas las comprobaciones y construye el reporte completo."""
    checks: list[CheckResult] = []
    checks.extend(check_environment())
    file_checks, env_endpoints = check_project_files(project_root)
    checks.extend(file_checks)
    checks.extend(check_python_modules())
    checks.extend(check_docker(timeout=timeout))

    if skip_services:
        checks.append(
            CheckResult(
                id="service.all",
                category="servicios",
                name="Comprobación de servicios en red",
                status="SKIP",
                summary="Omitida por bandera `--skip-services`.",
                details={"skipped": True},
            )
        )
    else:
        checks.extend(
            check_services(
                env_endpoints=env_endpoints,
                timeout=timeout,
                require_services=require_services,
            )
        )

    counts = {"OK": 0, "WARN": 0, "FAIL": 0, "SKIP": 0}
    for item in checks:
        counts[item.status] = counts.get(item.status, 0) + 1

    exit_code = 1 if counts["FAIL"] > 0 else 0

    limitations = [
        "Este diagnóstico es de solo lectura y NO garantiza que toda la aplicación funcione de extremo a extremo.",
        "Para Kafka y PostgreSQL solo comprueba conectividad TCP (puerto abierto != salud de tópicos, credenciales ni tablas).",
        "Para los módulos Python comprueba disponibilidad por `find_spec` y versión instalada, sin ejecutar cargas de datos ni inferencia ML.",
        "No lee ni imprime valores secretos del archivo `.env`.",
    ]

    return {
        "project_root": str(project_root),
        "exit_code": exit_code,
        "exit_codes_doc": EXIT_CODES_DOC,
        "summary": counts,
        "checks": [asdict(c) for c in checks],
        "limitations": limitations,
    }


def format_human_report(report: dict[str, Any]) -> str:
    """Formatea el reporte para lectura humana en terminal."""
    lines: list[str] = []
    lines.append("=" * 72)
    lines.append("Diagnóstico del proyecto Medical IoT (Arquitectura Lambda)")
    lines.append(f"Raíz evaluada: {report['project_root']}")
    lines.append("=" * 72)

    current_category = None
    for check in report["checks"]:
        if check["category"] != current_category:
            current_category = check["category"]
            lines.append(f"\n[{current_category.upper()}]")
        lines.append(f"  [{check['status']:4s}] {check['name']}: {check['summary']}")
        if check.get("action"):
            lines.append(f"         -> Acción sugerida: {check['action']}")

    counts = report["summary"]
    lines.append("\n" + "-" * 72)
    lines.append(
        f"Resumen: OK={counts['OK']} | WARN={counts['WARN']} | "
        f"FAIL={counts['FAIL']} | SKIP={counts['SKIP']} | Código de salida={report['exit_code']}"
    )
    lines.append("Alcance y límites:")
    for note in report["limitations"]:
        lines.append(f"  - {note}")
    lines.append("-" * 72)
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Diagnostica prerrequisitos y servicios de Medical IoT (solo lectura). "
            "Códigos de salida: 0=sin fallos críticos, 1=con FAIL, 2=error de CLI."
        )
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Imprime el diagnóstico en formato JSON estructurado.",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=None,
        help="Ruta raíz del proyecto a evaluar (por defecto se resuelve desde la ubicación de doctor.py).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=2.0,
        help="Tiempo máximo en segundos por comprobación de red/Docker (default: 2.0).",
    )
    parser.add_argument(
        "--require-services",
        action="store_true",
        help="Marca servicios inaccesibles como FAIL en lugar de WARN.",
    )
    parser.add_argument(
        "--skip-services",
        action="store_true",
        help="Omite la comprobación de conectividad de servicios en red.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.timeout <= 0:
        parser.error("--timeout debe ser un número positivo.")

    project_root = args.root.resolve() if args.root is not None else default_project_root()
    report = build_report(
        project_root=project_root,
        timeout=args.timeout,
        require_services=args.require_services,
        skip_services=args.skip_services,
    )

    if args.json:
        print(json.dumps(report, indent=2, ensure_ascii=False))
    else:
        print(format_human_report(report))

    return int(report["exit_code"])


if __name__ == "__main__":
    raise SystemExit(main())
