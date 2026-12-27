"""클러스터 테스트의 접속 정보. 값은 up.sh가 쓴 파일을 셸에서 환경변수로 올려서 받는다."""

import os
import subprocess
import tomllib
from dataclasses import dataclass

import pytest

from tests.static.manifests import ROOT


# 실패 출력에 fixture 값이 찍힌다. 비밀번호가 로그에 남지 않게 값을 보여 주지 않는다.
@dataclass(frozen=True, slots=True, repr=False)
class Connection:
    kafka_bootstrap: str
    kafka_ca: str
    loadgen_password: str
    streaming_password: str
    e2e_password: str
    cdc_fault_password: str
    local_ca: str
    registry_url: str
    registry_user: str
    registry_password: str
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_streaming: tuple[str, str]
    s3_e2e: tuple[str, str]
    s3_batch: tuple[str, str]
    clickhouse_url: str
    clickhouse_streaming_password: str
    clickhouse_e2e_password: str
    argocd_url: str
    argocd_admin_password: str
    image_registry_url: str
    image_registry_admin_password: str
    image_registry_push: tuple[str, str]
    image_registry_pull: tuple[str, str]
    grafana_url: str
    grafana_admin_password: str
    commerce_db: tuple[str, int, str]
    commerce_db_passwords: dict[str, str]


@pytest.fixture(scope="session")
def connection() -> Connection:
    env = os.environ
    return Connection(
        kafka_bootstrap=env["KAFKA_BOOTSTRAP_SERVERS"],
        kafka_ca=env["KAFKA_CA_FILE"],
        loadgen_password=env["KAFKA_LOADGEN_PASSWORD"],
        streaming_password=env["KAFKA_STREAMING_PASSWORD"],
        e2e_password=env["KAFKA_E2E_PASSWORD"],
        cdc_fault_password=env["CDC_FAULT_KAFKA_PASSWORD"],
        local_ca=env["LOCAL_CA_FILE"],
        registry_url=env["SCHEMA_REGISTRY_URL"],
        registry_user=env["SCHEMA_REGISTRY_USER"],
        registry_password=env["SCHEMA_REGISTRY_PASSWORD"],
        s3_endpoint=env["S3_ENDPOINT"],
        s3_access_key=env["S3_ACCESS_KEY"],
        s3_secret_key=env["S3_SECRET_KEY"],
        s3_streaming=(env["S3_STREAMING_ACCESS_KEY"], env["S3_STREAMING_SECRET_KEY"]),
        s3_e2e=(env["S3_E2E_ACCESS_KEY"], env["S3_E2E_SECRET_KEY"]),
        s3_batch=(env["S3_BATCH_ACCESS_KEY"], env["S3_BATCH_SECRET_KEY"]),
        clickhouse_url=env["CLICKHOUSE_URL"],
        clickhouse_streaming_password=env["CLICKHOUSE_STREAMING_PASSWORD"],
        clickhouse_e2e_password=env["CLICKHOUSE_E2E_PASSWORD"],
        argocd_url=env["ARGOCD_URL"],
        argocd_admin_password=env["ARGOCD_ADMIN_PASSWORD"],
        image_registry_url=env["IMAGE_REGISTRY_URL"],
        image_registry_admin_password=env["IMAGE_REGISTRY_ADMIN_PASSWORD"],
        image_registry_push=(env["IMAGE_REGISTRY_PUSH_USER"], env["IMAGE_REGISTRY_PUSH_PASSWORD"]),
        image_registry_pull=(env["IMAGE_REGISTRY_PULL_USER"], env["IMAGE_REGISTRY_PULL_PASSWORD"]),
        grafana_url=env["GRAFANA_URL"],
        grafana_admin_password=env["GRAFANA_ADMIN_PASSWORD"],
        commerce_db=(
            env["COMMERCE_DB_HOST"],
            int(env["COMMERCE_DB_PORT"]),
            env["COMMERCE_DB_NAME"],
        ),
        commerce_db_passwords={
            role: env[f"COMMERCE_DB_{role.upper()}_PASSWORD"]
            for role in ("loadgen", "debezium", "e2e", "migrator")
        },
    )


@pytest.fixture(scope="session")
def behavior_schema() -> str:
    """고정한 contracts 커밋의 행동 이벤트 스키마 원문."""
    lock = tomllib.loads((ROOT / "contracts.lock").read_text(encoding="utf-8"))
    contracts = os.environ.get("CONTRACTS_DIR", str(ROOT.parent / "contracts"))
    path = "schemas/avro/commerce/behavior/UserBehaviorEvent.avsc"
    shown = subprocess.run(  # noqa: S603  # 고정된 git 명령이고 커밋 값은 레포의 잠금 파일에서 온다
        ["git", "-C", contracts, "show", f"{lock['commit']}:{path}"],  # noqa: S607
        capture_output=True,
        text=True,
        check=True,
    )
    return shown.stdout


def run(*command: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    """레포 루트에서 명령을 실행하고 결과를 돌려준다. 실패해도 예외를 내지 않는다."""
    return subprocess.run(  # noqa: S603  # 테스트가 정한 고정 명령만 넘긴다
        command,
        capture_output=True,
        text=True,
        check=False,
        cwd=ROOT,
        env={**os.environ, **(env or {})},
    )
