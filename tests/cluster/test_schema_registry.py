"""호스트에서 스키마 레지스트리에 접속해 호환성, 암호화, 인증을 검증한다(INFRA-R6, R11, R12)."""

import json
import uuid
from collections.abc import Iterator

import httpx
import pytest

from tests.cluster.conftest import Connection, run

pytestmark = pytest.mark.cluster


@pytest.fixture
def registry(connection: Connection) -> Iterator[httpx.Client]:
    auth = (connection.registry_user, connection.registry_password)
    with httpx.Client(
        base_url=connection.registry_url, verify=connection.local_ca, auth=auth, timeout=15
    ) as client:
        yield client


def test_infra_r6_default_compatibility_is_full(registry: httpx.Client) -> None:
    """[INFRA-R6] 전역 호환성 수준은 FULL이다."""
    response = registry.get("/config")

    assert response.status_code == 200
    assert response.json()["compatibilityLevel"] == "FULL"


def test_infra_r6_contract_schema_registers_and_incompatible_change_is_rejected(
    registry: httpx.Client, behavior_schema: str
) -> None:
    """[INFRA-R6] 계약 스키마를 등록·조회할 수 있고, 기본값 없는 필드를 추가한 스키마는 거부된다."""
    # 실제 주제를 건드리지 않도록 테스트마다 새 주제를 쓰고 끝나면 지운다.
    subject = f"test-{uuid.uuid4().hex[:8]}-value"
    changed = json.loads(behavior_schema)
    changed["fields"].append({"name": "added_without_default", "type": "string"})
    try:
        registered = registry.post(
            f"/subjects/{subject}/versions", json={"schema": behavior_schema}
        )
        assert registered.status_code == 200, registered.text

        fetched = registry.get(f"/subjects/{subject}/versions/latest")
        assert fetched.status_code == 200
        assert json.loads(fetched.json()["schema"])["name"] == "UserBehaviorEvent"

        rejected = registry.post(
            f"/subjects/{subject}/versions", json={"schema": json.dumps(changed)}
        )
        assert rejected.status_code == 409, rejected.text
    finally:
        registry.delete(f"/subjects/{subject}")
        registry.delete(f"/subjects/{subject}", params={"permanent": "true"})


def test_infra_r11_plaintext_request_fails(connection: Connection) -> None:
    """[INFRA-R11] 평문(HTTP) 요청은 실패한다."""
    plain = connection.registry_url.replace("https://", "http://")
    auth = (connection.registry_user, connection.registry_password)

    try:
        response = httpx.get(f"{plain}/config", auth=auth, timeout=10)
    except httpx.TransportError:
        return
    assert response.status_code >= 400


def test_infra_r11_untrusted_ca_request_fails(connection: Connection) -> None:
    """[INFRA-R11] 로컬 CA를 신뢰하지 않는 클라이언트의 요청은 실패한다."""
    auth = (connection.registry_user, connection.registry_password)

    with pytest.raises(httpx.ConnectError):
        httpx.get(f"{connection.registry_url}/config", verify=connection.kafka_ca, auth=auth)


@pytest.mark.parametrize("password", [None, "wrong-password"])
def test_infra_r12_wrong_or_missing_credentials_are_rejected(
    connection: Connection, password: str | None
) -> None:
    """[INFRA-R12] 자격 증명이 없거나 틀리면 401로 거부된다."""
    auth = None if password is None else (connection.registry_user, password)

    response = httpx.get(
        f"{connection.registry_url}/config", verify=connection.local_ca, auth=auth, timeout=10
    )

    assert response.status_code == 401


def test_ingest_r7_contract_schema_is_registered_under_the_topic_subject(
    registry: httpx.Client, behavior_schema: str
) -> None:
    """[INGEST-R7] 띄운 뒤 주제 `<토픽>-value`의 최신 스키마가 고정한 계약의 스키마와 같다."""
    latest = registry.get("/subjects/commerce.behavior.v1-value/versions/latest")

    assert latest.status_code == 200, latest.text
    assert json.loads(latest.json()["schema"]) == json.loads(behavior_schema)


def test_ingest_r7_registering_again_adds_no_version(registry: httpx.Client) -> None:
    """[INGEST-R7] 등록 명령을 다시 실행해도 버전이 늘지 않는다."""
    versions = "/subjects/commerce.behavior.v1-value/versions"
    before = registry.get(versions).json()

    result = run("./scripts/register-schemas.sh")

    assert result.returncode == 0, result.stderr
    assert registry.get(versions).json() == before
