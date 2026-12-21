"""호스트에서 이미지 저장소에 접속해 암호화와 인증을 검증한다(INFRA-R21)."""

import httpx
import pytest

from tests.cluster.conftest import Connection

pytestmark = pytest.mark.cluster

ADMIN = "admin"
REPOSITORY = "tidelake/streaming"


def call(
    connection: Connection,
    method: str,
    path: str,
    auth: tuple[str, str] | None = None,
    url: str | None = None,
) -> httpx.Response:
    return httpx.request(
        method,
        f"{url or connection.image_registry_url}{path}",
        auth=auth,
        verify=connection.local_ca,
        timeout=15,
    )


def test_infra_r21_tls_and_password_are_accepted(connection: Connection) -> None:
    """[INFRA-R21] 로컬 CA로 검증한 TLS와 비밀번호로 접속하면 받는다."""
    auth = (ADMIN, connection.image_registry_admin_password)

    response = call(connection, "GET", "/api/v2.0/users/current", auth)

    assert response.status_code == httpx.codes.OK, response.text
    assert response.json()["username"] == ADMIN


def test_infra_r21_wrong_password_is_rejected(connection: Connection) -> None:
    """[INFRA-R21] 비밀번호가 틀리면 거부된다."""
    response = call(connection, "GET", "/api/v2.0/users/current", (ADMIN, "wrong"))

    assert response.status_code == httpx.codes.UNAUTHORIZED, response.text


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", f"/v2/{REPOSITORY}/manifests/probe"),
        ("POST", f"/v2/{REPOSITORY}/blobs/uploads/"),
        ("GET", "/v2/_catalog"),
    ],
    ids=["pull", "push", "list"],
)
def test_infra_r21_anonymous_pull_and_push_are_rejected(
    connection: Connection, method: str, path: str
) -> None:
    """[INFRA-R21] 인증 없이 이미지를 받거나 올리거나 목록을 보면 거부된다."""
    response = call(connection, method, path)

    assert response.status_code == httpx.codes.UNAUTHORIZED, response.text


def test_infra_r21_plaintext_request_is_rejected(connection: Connection) -> None:
    """[INFRA-R21] 같은 접속점에 평문(HTTP)으로 보내면 받지 않는다."""
    plain = connection.image_registry_url.replace("https://", "http://", 1)

    try:
        response = call(connection, "GET", "/v2/", url=plain)
    except httpx.TransportError:
        return

    assert response.status_code == httpx.codes.BAD_REQUEST, response.text
