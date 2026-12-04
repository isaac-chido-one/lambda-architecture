"""Pruebas unitarias para tools/doctor.py.

Usa directorios temporales y dobles de prueba para verificar detecciones de fallos
sin borrar ni modificar archivos reales del proyecto.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from tools import doctor


def _create_minimal_valid_project(root: Path, env_content: str | None = None) -> None:
    """Crea la estructura mínima esperada de archivos del proyecto en un directorio temporal."""
    (root / "docker-compose.yml").write_text("version: '3.8'\nservices: {}\n", encoding="utf-8")
    (root / "requirements.txt").write_text("pandas>=2.0.0,<3.0.0\n", encoding="utf-8")

    raw_dir = root / "data" / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "100.dat").write_bytes(b"fake-ecg-binary")
    (raw_dir / "100.hea").write_text("100 2 360 650000\n", encoding="utf-8")

    batch_dir = root / "batch"
    batch_dir.mkdir(parents=True, exist_ok=True)
    (batch_dir / "mlflow.db").write_bytes(b"")
    (batch_dir / "mlruns").mkdir(parents=True, exist_ok=True)

    default_env = (
        "DB_HOST=localhost\n"
        "DB_PORT=5432\n"
        "DB_NAME=medical_iot\n"
        "DB_USER=admin\n"
        "DB_PASSWORD=super_secret_do_not_leak\n"
        "KAFKA_BROKER=localhost:9092\n"
        "KAFKA_TOPIC_RAW=ecg_raw\n"
        "MLFLOW_URI=http://localhost:5001\n"
    )
    (root / ".env").write_text(env_content if env_content is not None else default_env, encoding="utf-8")


class TestDoctorFilesAndSecrets(unittest.TestCase):
    def test_missing_prerequisites_detected_in_temp_dir(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Solo creamos docker-compose.yml; faltan .env, requirements.txt, 100.dat y 100.hea
            (root / "docker-compose.yml").write_text("services: {}\n", encoding="utf-8")

            checks, _ = doctor.check_project_files(root)
            by_id = {c.id: c for c in checks}

            self.assertEqual(by_id["file.docker_compose"].status, "OK")
            self.assertEqual(by_id["file.requirements"].status, "FAIL")
            self.assertEqual(by_id["file.mitbih_dat"].status, "FAIL")
            self.assertEqual(by_id["file.mitbih_hea"].status, "FAIL")
            self.assertEqual(by_id["file.env"].status, "FAIL")
            self.assertEqual(by_id["file.mlflow_db"].status, "WARN")

    def test_mlflow_db_as_directory_reports_fail(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _create_minimal_valid_project(root)
            (root / "batch" / "mlflow.db").unlink()
            (root / "batch" / "mlflow.db").mkdir()

            checks, _ = doctor.check_project_files(root)
            by_id = {c.id: c for c in checks}

            self.assertEqual(by_id["file.mlflow_db"].status, "FAIL")
            self.assertTrue(by_id["file.mlflow_db"].details.get("is_dir"))

    def test_env_never_leaks_secret_values(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            secret_token = "SECRET_PASSWORD_XYZ_98765"
            env_content = (
                "DB_HOST=localhost\n"
                "DB_PORT=5432\n"
                "DB_NAME=medical_iot\n"
                "DB_USER=admin\n"
                f"DB_PASSWORD={secret_token}\n"
                "KAFKA_BROKER=localhost:9092\n"
                "KAFKA_TOPIC_RAW=ecg_raw\n"
                "MLFLOW_URI=http://localhost:5001\n"
            )
            _create_minimal_valid_project(root, env_content=env_content)

            report = doctor.build_report(root, timeout=0.5, skip_services=True)
            json_output = json.dumps(report, ensure_ascii=False)
            human_output = doctor.format_human_report(report)

            self.assertNotIn(secret_token, json_output)
            self.assertNotIn(secret_token, human_output)

    def test_env_placeholder_values_trigger_warn(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            env_content = (
                "DB_HOST=localhost\n"
                "DB_PORT=5432\n"
                "DB_NAME=medical_iot\n"
                "DB_USER=tu_usuario_aqui\n"
                "DB_PASSWORD=tu_password_aqui\n"
                "KAFKA_BROKER=localhost:9092\n"
                "KAFKA_TOPIC_RAW=ecg_raw\n"
                "MLFLOW_URI=http://localhost:5001\n"
            )
            _create_minimal_valid_project(root, env_content=env_content)

            checks, _ = doctor.check_project_files(root)
            by_id = {c.id: c for c in checks}

            self.assertEqual(by_id["file.env"].status, "WARN")
            self.assertEqual(
                by_id["file.env"].details["placeholder_keys"],
                ["DB_PASSWORD", "DB_USER"],
            )


class TestDoctorModulesDockerAndServices(unittest.TestCase):
    def test_pandas_v3_detected_as_fail(self) -> None:
        def fake_find_spec(name: str) -> object:
            return object()

        def fake_version(pip_name: str, import_name: str) -> str:
            return "3.1.0" if import_name == "pandas" else "1.0.0"

        with (
            mock.patch("tools.doctor.importlib.util.find_spec", side_effect=fake_find_spec),
            mock.patch("tools.doctor._get_package_version", side_effect=fake_version),
        ):
            checks = doctor.check_python_modules()
            by_id = {c.id: c for c in checks}
            self.assertEqual(by_id["module.pandas"].status, "FAIL")
            self.assertEqual(by_id["module.kafka"].status, "OK")

    def test_docker_not_installed_vs_daemon_unreachable(self) -> None:
        with (
            mock.patch("tools.doctor.is_running_in_container", return_value=False),
            mock.patch("tools.doctor.shutil.which", return_value=None),
        ):
            checks = doctor.check_docker(timeout=1.0)
            self.assertEqual(checks[0].status, "FAIL")
            self.assertIn("no está instalado", checks[0].summary.lower())

        def fake_run_cmd(cmd: list[str], timeout: float) -> tuple[int, str, str]:
            if "--version" in cmd:
                return 0, "Docker version 29.10.0", ""
            if "compose" in cmd:
                return 0, "Docker Compose version v2.29.0", ""
            return 1, "", "permission denied while trying to connect to docker.sock"

        with (
            mock.patch("tools.doctor.is_running_in_container", return_value=False),
            mock.patch("tools.doctor.shutil.which", return_value="/usr/bin/docker"),
            mock.patch("tools.doctor._run_cmd", side_effect=fake_run_cmd),
        ):
            checks = doctor.check_docker(timeout=1.0)
            by_id = {c.id: c for c in checks}
            self.assertEqual(by_id["docker.cli"].status, "OK")
            self.assertEqual(by_id["docker.daemon"].status, "WARN")
            self.assertFalse(by_id["docker.daemon"].details["daemon_reachable"])

    def test_services_separate_tcp_open_from_app_health(self) -> None:
        def fake_tcp(host: str, port: int, timeout: float) -> tuple[bool, str | None]:
            # Todos los puertos abiertos excepto grafana (3000)
            if port == 3000:
                return False, "Connection refused"
            return True, None

        def fake_http(url: str, timeout: float) -> tuple[bool, int | None, str]:
            if "5001" in url:
                return False, 403, "HTTP 403 Forbidden"
            return True, 200, "HTTP 200"

        with (
            mock.patch.dict(os.environ, {}, clear=True),
            mock.patch("tools.doctor.is_running_in_container", return_value=False),
            mock.patch("tools.doctor._check_tcp_port", side_effect=fake_tcp),
            mock.patch("tools.doctor._check_http_endpoint", side_effect=fake_http),
        ):
            checks = doctor.check_services({}, timeout=0.5, require_services=False)
            by_id = {c.id: c for c in checks}

            # Kafka: TCP OK pero app_check explicitly not_checked
            self.assertEqual(by_id["service.kafka"].status, "OK")
            self.assertTrue(by_id["service.kafka"].details["tcp_reachable"])
            self.assertEqual(by_id["service.kafka"].details["app_check"], "not_checked")

            # MLflow: TCP OK pero HTTP 403 -> FAIL
            self.assertEqual(by_id["service.mlflow"].status, "FAIL")
            self.assertTrue(by_id["service.mlflow"].details["tcp_reachable"])
            self.assertEqual(by_id["service.mlflow"].details["app_check"], "error")

            # FastAPI: TCP OK y HTTP 200 -> OK
            self.assertEqual(by_id["service.serving_api"].status, "OK")
            self.assertEqual(by_id["service.serving_api"].details["app_check"], "ok")

            # Grafana: TCP cerrado -> WARN (si no se pasó --require-services)
            self.assertEqual(by_id["service.grafana"].status, "WARN")
            self.assertFalse(by_id["service.grafana"].details["tcp_reachable"])


class TestDoctorCLIAndCWDIndependence(unittest.TestCase):
    def test_json_and_human_outputs_are_consistent_and_cwd_independent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "fake_repo"
            root.mkdir()
            _create_minimal_valid_project(root)
            # Removemos 100.dat para provocar exit_code = 1
            (root / "data" / "raw" / "100.dat").unlink()

            other_cwd = Path(tmp) / "elsewhere"
            other_cwd.mkdir()

            original_cwd = Path.cwd()
            try:
                os.chdir(other_cwd)
                buf_json = io.StringIO()
                with contextlib.redirect_stdout(buf_json):
                    rc_json = doctor.main(["--root", str(root), "--skip-services", "--json"])
                parsed = json.loads(buf_json.getvalue())

                buf_human = io.StringIO()
                with contextlib.redirect_stdout(buf_human):
                    rc_human = doctor.main(["--root", str(root), "--skip-services"])
                human_text = buf_human.getvalue()
            finally:
                os.chdir(original_cwd)

            self.assertEqual(rc_json, 1)
            self.assertEqual(rc_human, 1)
            self.assertEqual(parsed["exit_code"], 1)
            self.assertEqual(parsed["project_root"], str(root.resolve()))
            self.assertIn(f"FAIL={parsed['summary']['FAIL']}", human_text)
            self.assertIn("data/raw/100.dat", human_text)


if __name__ == "__main__":
    unittest.main()
