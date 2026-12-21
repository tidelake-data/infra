"""호스트에서 ClickHouse에 접속해 암호화, 인증, 계정별 권한을 검증한다(INFRA-R19, R20)."""

import uuid

import httpx
import pytest

from tests.cluster.conftest import Connection, run

pytestmark = pytest.mark.cluster

POD = "chi-tidelake-main-0-0-0"
# 계정에 지울 권한이 없어 같은 테이블을 계속 쓴다. 행은 하루 뒤에 지워진다.
PROBE_TABLE = "gold.infra_probe"
CREATE_PROBE = (
    f"CREATE TABLE IF NOT EXISTS {PROBE_TABLE} (id String, created DateTime DEFAULT now())"
    " ENGINE = MergeTree ORDER BY id TTL created + INTERVAL 1 DAY"
)
# 비밀번호가 틀리거나 계정이 없으면 516, 비밀번호를 아예 보내지 않으면 194(REQUIRED_PASSWORD)다.
REJECTED_LOGIN = {"516", "194"}
ACCESS_DENIED = "497"


def query(
    connection: Connection, user: str | None, password: str, sql: str, url: str | None = None
) -> httpx.Response:
    return httpx.post(
        url or connection.clickhouse_url,
        content=sql,
        auth=None if user is None else (user, password),
        verify=connection.local_ca,
        timeout=15,
    )


def as_streaming(connection: Connection, sql: str) -> httpx.Response:
    return query(connection, "streaming", connection.clickhouse_streaming_password, sql)


def as_e2e(connection: Connection, sql: str) -> httpx.Response:
    return query(connection, "e2e", connection.clickhouse_e2e_password, sql)


def error_code(response: httpx.Response) -> str | None:
    code: str | None = response.headers.get("X-ClickHouse-Exception-Code")
    return code


@pytest.fixture(scope="module")
def probe_row(connection: Connection) -> str:
    """streaming 계정으로 시험용 테이블을 만들고 한 행을 쓴다. 그 행의 id를 돌려준다."""
    created = as_streaming(connection, CREATE_PROBE)
    assert created.status_code == httpx.codes.OK, created.text
    row = uuid.uuid4().hex
    inserted = as_streaming(connection, f"INSERT INTO {PROBE_TABLE} (id) VALUES ('{row}')")  # noqa: S608  # 테스트가 만든 값이다
    assert inserted.status_code == httpx.codes.OK, inserted.text
    return row


def test_infra_r19_tls_and_password_are_accepted(connection: Connection) -> None:
    """[INFRA-R19] 로컬 CA로 검증한 TLS와 비밀번호로 접속하면 받는다."""
    response = as_e2e(connection, "SELECT 1")

    assert response.status_code == httpx.codes.OK, response.text
    assert response.text.strip() == "1"


def test_infra_r19_plaintext_request_is_rejected(connection: Connection) -> None:
    """[INFRA-R19] 같은 접속점에 평문(HTTP)으로 보내면 받지 않는다."""
    plain = connection.clickhouse_url.replace("https://", "http://", 1)

    try:
        response = query(connection, "e2e", connection.clickhouse_e2e_password, "SELECT 1", plain)
    except httpx.TransportError:
        return

    assert response.status_code != httpx.codes.OK


@pytest.mark.parametrize(("port", "is_open"), [(8123, False), (9000, False), (8443, True)])
def test_infra_r19_server_listens_only_on_tls_ports(port: int, is_open: bool) -> None:
    """[INFRA-R19] 서버 안에서 봐도 평문 포트(8123, 9000)는 닫혀 있고 HTTPS 포트만 열려 있다."""
    probe = f"exec 3<>/dev/tcp/127.0.0.1/{port}"

    result = run("kubectl", "--namespace", "clickhouse", "exec", POD, "--", "bash", "-c", probe)

    assert (result.returncode == 0) == is_open, result.stderr


def test_infra_r19_services_expose_no_plaintext_port() -> None:
    """[INFRA-R19] ClickHouse의 서비스에 평문 포트가 없다."""
    names = r"jsonpath={range .items[*]}{range .spec.ports[*]}{.name}{'\n'}{end}{end}"

    listed = run("kubectl", "--namespace", "clickhouse", "get", "services", "--output", names)

    assert listed.returncode == 0, listed.stderr
    assert {"http", "tcp"}.isdisjoint(listed.stdout.split())
    assert "https" in listed.stdout.split()


def test_infra_r19_request_without_password_is_rejected(connection: Connection) -> None:
    """[INFRA-R19] 비밀번호 없는 접속(기본 계정, 서비스 계정 모두)은 거부된다."""
    anonymous = query(connection, None, "", "SELECT 1")
    no_password = query(connection, "e2e", "", "SELECT 1")
    wrong_password = query(connection, "e2e", "wrong", "SELECT 1")

    for response in (anonymous, no_password, wrong_password):
        assert response.status_code != httpx.codes.OK
        assert error_code(response) in REJECTED_LOGIN, response.text


def test_infra_r20_streaming_writes_to_gold(connection: Connection, probe_row: str) -> None:
    """[INFRA-R20] streaming 계정은 gold에 테이블을 만들고 쓰고 읽는다."""
    read = as_streaming(connection, f"SELECT count() FROM {PROBE_TABLE} WHERE id = '{probe_row}'")  # noqa: S608  # 테스트가 만든 값이다

    assert read.status_code == httpx.codes.OK, read.text
    assert read.text.strip() == "1"


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE TABLE default.infra_probe (id String) ENGINE = MergeTree ORDER BY id",
        "CREATE DATABASE infra_probe",
        f"DROP TABLE {PROBE_TABLE}",
        "SELECT count() FROM system.users",
    ],
)
def test_infra_r20_streaming_is_limited_to_writing_gold(
    connection: Connection, probe_row: str, sql: str
) -> None:
    """[INFRA-R20] streaming 계정은 gold 밖에 쓰거나 테이블을 지우거나 계정 목록을 볼 수 없다."""
    assert probe_row
    response = as_streaming(connection, sql)

    assert response.status_code != httpx.codes.OK
    assert error_code(response) == ACCESS_DENIED, response.text


def test_infra_r20_e2e_reads_gold(connection: Connection, probe_row: str) -> None:
    """[INFRA-R20] e2e 계정은 gold를 읽는다."""
    read = as_e2e(connection, f"SELECT count() FROM {PROBE_TABLE} WHERE id = '{probe_row}'")  # noqa: S608  # 테스트가 만든 값이다

    assert read.status_code == httpx.codes.OK, read.text
    assert read.text.strip() == "1"


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO gold.infra_probe (id) VALUES ('e2e')",
        "CREATE TABLE gold.infra_probe_e2e (id String) ENGINE = MergeTree ORDER BY id",
        f"DROP TABLE {PROBE_TABLE}",
    ],
)
def test_infra_r20_e2e_cannot_write(connection: Connection, probe_row: str, sql: str) -> None:
    """[INFRA-R20] e2e 계정은 gold에 쓰거나 테이블을 만들거나 지울 수 없다."""
    assert probe_row
    response = as_e2e(connection, sql)

    assert response.status_code != httpx.codes.OK
    assert error_code(response) == ACCESS_DENIED, response.text
