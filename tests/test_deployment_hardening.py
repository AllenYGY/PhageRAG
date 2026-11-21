from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from lightrag_graph_platform.ledger import Ledger
from lightrag_graph_platform.models import AliasRecord

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ROOT / "compose.yaml"
INIT_SCRIPT = ROOT / "scripts" / "deployment" / "init-var.sh"
HEALTH_SCRIPT = ROOT / "scripts" / "deployment" / "check_health.py"
ALIAS_SCRIPT = ROOT / "scripts" / "deployment" / "alias_recovery.py"


def _compose_environment(tmp_path: Path) -> Path:
    env_file = tmp_path / "compose.env"
    env_file.write_text(
        "\n".join(
            (
                "LGP_NEO4J_PASSWORD=placeholder-password",
                "LGP_ADMIN_TOKEN=placeholder-token",
                "LGP_SOURCE_ROOT=/tmp/read-only-source",
                "LGP_RUNTIME_UID=10001",
                "LGP_RUNTIME_GID=10001",
            )
        )
        + "\n",
        encoding="utf-8",
    )
    return env_file


def test_compose_resolves_shared_volume_and_health_contract(tmp_path: Path) -> None:
    if shutil.which("docker") is None:
        pytest.skip("docker CLI is unavailable")
    version = subprocess.run(
        ["docker", "compose", "version"],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=False,
    )
    if version.returncode != 0:
        pytest.skip("docker compose plugin is unavailable")

    env_file = _compose_environment(tmp_path)
    resolved = subprocess.run(
        ["docker", "compose", "--env-file", str(env_file), "config", "--format", "json"],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=False,
    )
    assert resolved.returncode == 0, resolved.stderr
    payload = json.loads(resolved.stdout)
    services = payload["services"]

    for service_name in ("var-init", "api"):
        volumes = services[service_name]["volumes"]
        assert any(
            volume["type"] == "volume"
            and volume["source"] == "graph_var"
            and volume["target"] == "/app/var"
            for volume in volumes
        )
        assert not any(
            volume["type"] == "bind"
            and volume["target"] == "/app/var"
            for volume in volumes
        )

    assert services["var-init"]["user"] == "0:0"
    assert services["api"]["user"] == "10001:10001"
    assert services["api"]["depends_on"]["var-init"]["condition"] == (
        "service_completed_successfully"
    )
    assert services["api"]["healthcheck"]["test"] == [
        "CMD",
        "python",
        "/app/scripts/deployment/check_health.py",
    ]
    assert services["neo4j"]["image"] == (
        "neo4j:5.26.32-community@"
        "sha256:f1e52d4dc6da122468c4a3c1050a4f5e117f6d3268625237c34d49166f0d6082"
    )
    assert payload["volumes"]["graph_var"]["name"] == "lightrag-graph-platform_graph_var"


def test_image_and_compose_use_the_same_configurable_runtime_identity() -> None:
    dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    compose = COMPOSE.read_text(encoding="utf-8")

    assert "ARG LGP_RUNTIME_UID=10001" in dockerfile
    assert "ARG LGP_RUNTIME_GID=10001" in dockerfile
    assert "USER ${LGP_RUNTIME_UID}:${LGP_RUNTIME_GID}" in dockerfile
    assert "LGP_RUNTIME_UID: ${LGP_RUNTIME_UID:-10001}" in compose
    assert "LGP_RUNTIME_GID: ${LGP_RUNTIME_GID:-10001}" in compose
    assert 'user: "${LGP_RUNTIME_UID:-10001}:${LGP_RUNTIME_GID:-10001}"' in compose


def test_compose_preserves_offline_neo4j_image_override(tmp_path: Path) -> None:
    if shutil.which("docker") is None:
        pytest.skip("docker CLI is unavailable")
    version = subprocess.run(
        ["docker", "compose", "version"],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=False,
    )
    if version.returncode != 0:
        pytest.skip("docker compose plugin is unavailable")

    env_file = _compose_environment(tmp_path)
    environment = os.environ.copy()
    environment["LGP_NEO4J_IMAGE"] = "neo4j:5.26.32-community-offline-check"
    resolved = subprocess.run(
        ["docker", "compose", "--env-file", str(env_file), "config", "--format", "json"],
        cwd=ROOT,
        env=environment,
        text=True,
        capture_output=True,
        check=False,
    )
    assert resolved.returncode == 0, resolved.stderr
    payload = json.loads(resolved.stdout)
    assert payload["services"]["neo4j"]["image"] == (
        "neo4j:5.26.32-community-offline-check"
    )


def test_init_script_migrates_legacy_var_once(tmp_path: Path) -> None:
    var_root = tmp_path / "graph-var"
    legacy_root = tmp_path / "legacy-var"
    legacy_root.mkdir()
    (legacy_root / "lightrag-ledger.duckdb").write_bytes(b"ledger")

    environment = os.environ.copy()
    environment.update(
        {
            "LGP_VAR_ROOT": str(var_root),
            "LGP_LEGACY_VAR_ROOT": str(legacy_root),
            "LGP_RUNTIME_UID": str(getattr(os, "getuid", lambda: 65534)()),
            "LGP_RUNTIME_GID": str(getattr(os, "getgid", lambda: 65534)()),
        }
    )
    subprocess.run(
        ["/bin/sh", str(INIT_SCRIPT)],
        cwd=ROOT,
        env=environment,
        text=True,
        capture_output=True,
        check=True,
    )

    assert (var_root / "lightrag-ledger.duckdb").read_bytes() == b"ledger"
    expected_dirs = (
        "lake",
        "analytics",
        "graph-build",
        "graph-build/neo4j-import",
        "rebuild",
        "recovery-import",
        "backups",
        "evaluation",
    )
    for relative_path in expected_dirs:
        assert (var_root / relative_path).is_dir()
    assert (var_root / ".legacy-var-imported").is_file()
    assert (var_root / ".runtime-owner").read_text(encoding="utf-8").strip() == (
        f"{environment['LGP_RUNTIME_UID']}:{environment['LGP_RUNTIME_GID']}"
    )

    (legacy_root / "later-file.txt").write_text("must not be copied", encoding="utf-8")
    subprocess.run(
        ["/bin/sh", str(INIT_SCRIPT)],
        cwd=ROOT,
        env=environment,
        text=True,
        capture_output=True,
        check=True,
    )
    assert not (var_root / "later-file.txt").exists()


def test_init_script_retries_an_interrupted_legacy_copy(tmp_path: Path) -> None:
    var_root = tmp_path / "graph-var"
    legacy_root = tmp_path / "legacy-var"
    var_root.mkdir()
    legacy_root.mkdir()
    (var_root / "partial.txt").write_text("partial", encoding="utf-8")
    (var_root / ".legacy-var-importing").write_text("", encoding="utf-8")
    (legacy_root / "complete.txt").write_text("complete", encoding="utf-8")

    environment = os.environ.copy()
    environment.update(
        {
            "LGP_VAR_ROOT": str(var_root),
            "LGP_LEGACY_VAR_ROOT": str(legacy_root),
            "LGP_RUNTIME_UID": str(getattr(os, "getuid", lambda: 65534)()),
            "LGP_RUNTIME_GID": str(getattr(os, "getgid", lambda: 65534)()),
        }
    )
    subprocess.run(
        ["/bin/sh", str(INIT_SCRIPT)],
        cwd=ROOT,
        env=environment,
        text=True,
        capture_output=True,
        check=True,
    )

    assert (var_root / "partial.txt").is_file()
    assert (var_root / "complete.txt").read_text(encoding="utf-8") == "complete"
    assert not (var_root / ".legacy-var-importing").exists()
    assert (var_root / ".legacy-var-imported").is_file()


def test_alias_recovery_exports_review_status(tmp_path: Path) -> None:
    ledger_path = tmp_path / "ledger.duckdb"
    output = tmp_path / "aliases.csv"
    ledger = Ledger(ledger_path)
    try:
        ledger.upsert_alias(
            AliasRecord(
                dataset_id="lightrag-biomedical",
                entity_key="entity:approved",
                alias="approved alias",
                source="recovery-test",
                relationship="exact",
                confidence=0.9,
                review_status="approved",
            )
        )
    finally:
        ledger.close()

    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(
        (str(ROOT / "src"), environment.get("PYTHONPATH", ""))
    )
    result = subprocess.run(
        [
            sys.executable,
            str(ALIAS_SCRIPT),
            "export",
            "--ledger",
            str(ledger_path),
            "--dataset",
            "lightrag-biomedical",
            "--output",
            str(output),
        ],
        cwd=ROOT,
        env=environment,
        text=True,
        capture_output=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    lines = output.read_text(encoding="utf-8").splitlines()
    assert lines[0] == (
        "dataset_id,entity_key,alias,source,relationship,confidence,review_status"
    )
    assert "entity:approved" in lines[1]
    assert lines[1].endswith(",approved")


def test_healthcheck_uses_liveness_and_treats_readiness_503_as_unhealthy(
    tmp_path: Path,
) -> None:
    class Handler(BaseHTTPRequestHandler):
        readiness_status = 503

        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/health":
                status = 200
            elif self.path == "/ready":
                status = self.readiness_status
            else:
                status = 404
            self.send_response(status)
            self.end_headers()
            self.wfile.write(b"status")

        def log_message(self, format: str, *args: object) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base_url = f"http://127.0.0.1:{server.server_port}"
        environment = os.environ.copy()
        environment.update(
            {
                "LGP_HEALTHCHECK_BASE_URL": base_url,
                "LGP_HEALTHCHECK_LIVENESS_PATH": "/health",
                "LGP_HEALTHCHECK_READINESS_PATH": "/ready",
                "LGP_HEALTHCHECK_TIMEOUT_SECONDS": "1",
                "PYTHONPATH": os.pathsep.join(
                    (str(ROOT / "src"), environment.get("PYTHONPATH", ""))
                ),
            }
        )

        liveness = subprocess.run(
            [sys.executable, str(HEALTH_SCRIPT)],
            cwd=ROOT,
            env=environment,
            text=True,
            capture_output=True,
            check=False,
        )
        assert liveness.returncode == 0, liveness.stderr

        environment["LGP_HEALTHCHECK_READINESS_ENABLED"] = "true"
        not_ready = subprocess.run(
            [sys.executable, str(HEALTH_SCRIPT)],
            cwd=ROOT,
            env=environment,
            text=True,
            capture_output=True,
            check=False,
        )
        assert not_ready.returncode == 1
        assert "HTTP 503" in not_ready.stderr

        Handler.readiness_status = 200
        ready = subprocess.run(
            [sys.executable, str(HEALTH_SCRIPT)],
            cwd=ROOT,
            env=environment,
            text=True,
            capture_output=True,
            check=False,
        )
        assert ready.returncode == 0, ready.stderr
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_runbooks_cover_named_volume_alias_and_recovery_drill() -> None:
    migration = (ROOT / "docs" / "migration_runbook.md").read_text(encoding="utf-8")
    recovery = (ROOT / "docs" / "recovery_runbook.md").read_text(encoding="utf-8")
    env_example = (ROOT / ".env.example").read_text(encoding="utf-8")

    for document in (migration, recovery):
        assert "named volume" in document
        assert "Alias CSV" in document
        assert "/ready" in document
        assert "不要删除" in document

    assert "alias_recovery.py export" in recovery
    assert "alias_recovery.py replay" in recovery
    assert "隔离恢复演练" in recovery
    assert "LGP_HEALTHCHECK_READINESS_ENABLED=true" in env_example
    assert "LGP_HEALTHCHECK_READINESS_PATH=/ready" in env_example
    assert "LGP_RUNTIME_UID=10001" in env_example
    assert "LGP_RUNTIME_GID=10001" in env_example
