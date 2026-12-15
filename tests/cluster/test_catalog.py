"""호스트에서 Iceberg REST 카탈로그에 접속해 암호화, 인증, 권한을 검증한다(INFRA-R15)."""

import os
import uuid

import httpx
import pytest

from tests.cluster.conftest import Connection

pytestmark = pytest.mark.cluster

WAREHOUSE = "lakehouse"


def catalog_uri() -> str:
    return os.environ["CATALOG_URI"]


def credential(name: str) -> tuple[str, str]:
    prefix = f"CATALOG_{name.upper()}"
    return os.environ[f"{prefix}_CLIENT_ID"], os.environ[f"{prefix}_CLIENT_SECRET"]


def token_request(verify: str, client: tuple[str, str], uri: str | None = None) -> httpx.Response:
    return httpx.post(
        f"{uri or catalog_uri()}/v1/oauth/tokens",
        data={
            "grant_type": "client_credentials",
            "client_id": client[0],
            "client_secret": client[1],
            "scope": "PRINCIPAL_ROLE:ALL",
        },
        verify=verify,
        timeout=15,
    )


def session(connection: Connection, name: str) -> httpx.Client:
    """계정으로 토큰을 받아 카탈로그의 접두 경로까지 맞춘 클라이언트를 만든다."""
    issued = token_request(connection.local_ca, credential(name))
    assert issued.status_code == 200, issued.text
    headers = {"Authorization": f"Bearer {issued.json()['access_token']}"}
    config = httpx.get(
        f"{catalog_uri()}/v1/config",
        params={"warehouse": WAREHOUSE},
        headers=headers,
        verify=connection.local_ca,
        timeout=15,
    )
    assert config.status_code == 200, config.text
    prefix = config.json().get("overrides", {}).get("prefix", WAREHOUSE)
    return httpx.Client(
        base_url=f"{catalog_uri()}/v1/{prefix}",
        headers=headers,
        verify=connection.local_ca,
        timeout=15,
    )


def test_infra_r15_plaintext_request_fails(connection: Connection) -> None:
    """[INFRA-R15] 평문(HTTP) 요청은 실패한다."""
    plain = catalog_uri().replace("https://", "http://")

    try:
        response = token_request(connection.local_ca, credential("e2e"), uri=plain)
    except httpx.TransportError:
        return
    assert response.status_code >= 400


def test_infra_r15_untrusted_ca_request_fails(connection: Connection) -> None:
    """[INFRA-R15] 로컬 CA를 신뢰하지 않는 클라이언트의 요청은 실패한다."""
    with pytest.raises(httpx.ConnectError):
        token_request(connection.kafka_ca, credential("e2e"))


def test_infra_r15_request_without_token_is_rejected(connection: Connection) -> None:
    """[INFRA-R15] 토큰 없는 요청은 401로 거부된다."""
    response = httpx.get(
        f"{catalog_uri()}/v1/config",
        params={"warehouse": WAREHOUSE},
        verify=connection.local_ca,
        timeout=15,
    )

    assert response.status_code == 401


def test_infra_r15_wrong_client_secret_gets_no_token(connection: Connection) -> None:
    """[INFRA-R15] 틀린 비밀값으로는 토큰을 받지 못한다."""
    client_id, _ = credential("e2e")

    response = token_request(connection.local_ca, (client_id, "wrong-secret"))

    assert response.status_code in (400, 401)
    assert "access_token" not in response.text


def test_infra_r15_streaming_manages_content_and_e2e_only_reads(connection: Connection) -> None:
    """[INFRA-R15] 스트리밍 계정은 네임스페이스를 만들 수 있고, 검증용 계정은 읽기만 된다."""
    namespace = f"test_{uuid.uuid4().hex[:10]}"
    with session(connection, "streaming") as writer, session(connection, "e2e") as reader:
        denied = reader.post("/namespaces", json={"namespace": [namespace]})
        created = writer.post("/namespaces", json={"namespace": [namespace]})
        try:
            listed = reader.get("/namespaces")

            assert denied.status_code == 403, denied.text
            assert created.status_code == 200, created.text
            assert listed.status_code == 200, listed.text
            assert [namespace] in listed.json()["namespaces"]
        finally:
            writer.delete(f"/namespaces/{namespace}")
