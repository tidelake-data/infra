"""호스트에서 이미지 저장소에 접속해 암호화, 인증, 계정별 권한을 검증한다(INFRA-R21, R22)."""

import httpx
import pytest

from tests.cluster.conftest import Connection

pytestmark = pytest.mark.cluster

ADMIN = "admin"
PROJECT = "tidelake"
REPOSITORY = f"{PROJECT}/streaming"
# 올리기를 시작만 하고 끝내지 않는 시험용 저장소 이름. 이미지는 남지 않는다.
PROBE_REPOSITORY = f"{PROJECT}/infra-probe"
REJECTED = {httpx.codes.UNAUTHORIZED, httpx.codes.FORBIDDEN}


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


def registry_token(connection: Connection, account: tuple[str, str]) -> str:
    """저장소(Docker 레지스트리 API)에 쓸 토큰을 받는다. 계정에 없는 동작은 토큰에서 빠진다."""
    scope = f"repository:{PROBE_REPOSITORY}:pull,push"
    path = f"/service/token?service=harbor-registry&scope={scope}"
    response = call(connection, "GET", path, account)
    assert response.status_code == httpx.codes.OK, response.text
    token: str = response.json()["token"]
    return token


def start_upload(connection: Connection, account: tuple[str, str]) -> httpx.Response:
    return httpx.post(
        f"{connection.image_registry_url}/v2/{PROBE_REPOSITORY}/blobs/uploads/",
        headers={"Authorization": f"Bearer {registry_token(connection, account)}"},
        verify=connection.local_ca,
        timeout=15,
    )


def test_infra_r22_push_account_can_upload(connection: Connection) -> None:
    """[INFRA-R22] 올리는 계정은 프로젝트에 올리기를 시작할 수 있다."""
    response = start_upload(connection, connection.image_registry_push)

    assert response.status_code == httpx.codes.ACCEPTED, response.text


def test_infra_r22_pull_account_cannot_upload(connection: Connection) -> None:
    """[INFRA-R22] 받는 계정으로는 올리기가 거부된다."""
    response = start_upload(connection, connection.image_registry_pull)

    assert response.status_code in REJECTED, response.text


def test_infra_r22_pull_account_can_read_the_project(connection: Connection) -> None:
    """[INFRA-R22] 받는 계정은 프로젝트의 이미지를 읽는다(없는 이미지는 '없음'으로 답한다)."""
    token = registry_token(connection, connection.image_registry_pull)

    response = httpx.get(
        f"{connection.image_registry_url}/v2/{PROBE_REPOSITORY}/manifests/missing",
        headers={"Authorization": f"Bearer {token}"},
        verify=connection.local_ca,
        timeout=15,
    )

    assert response.status_code == httpx.codes.NOT_FOUND, response.text


@pytest.mark.parametrize("account", ["push", "pull"])
@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("POST", "/api/v2.0/projects"),
        ("DELETE", f"/api/v2.0/projects/{PROJECT}"),
        ("POST", "/api/v2.0/robots"),
        ("GET", "/api/v2.0/users"),
    ],
    ids=["create-project", "delete-project", "create-robot", "list-users"],
)
def test_infra_r22_accounts_cannot_manage_projects_or_accounts(
    connection: Connection, account: str, method: str, path: str
) -> None:
    """[INFRA-R22] 두 계정 모두 프로젝트와 계정을 만들거나 지우거나 계정 목록을 볼 수 없다."""
    credentials = getattr(connection, f"image_registry_{account}")
    # 형식이 맞는 요청이어야 권한 판정까지 간다(형식이 틀리면 400이 먼저 나온다).
    access = [{"resource": "repository", "action": "pull"}]
    body = {
        "project_name": "infra-probe-denied",
        "name": "infra-probe-denied",
        "level": "project",
        "duration": -1,
        "permissions": [{"kind": "project", "namespace": PROJECT, "access": access}],
    }

    response = httpx.request(
        method,
        f"{connection.image_registry_url}{path}",
        auth=credentials,
        json=body if method == "POST" else None,
        verify=connection.local_ca,
        timeout=15,
    )

    assert response.status_code in REJECTED, response.text
