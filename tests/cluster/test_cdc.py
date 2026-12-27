"""원천 DB와 변경 수집 커넥터가 선언대로 떠서 도는지 검증한다(CDC-R1, R2, R4, R5, R6, R8)."""

import json
import time
import uuid
from collections.abc import Iterator
from typing import Any

import httpx
import psycopg
import pytest
from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition
from psycopg import sql

from tests.cluster.conftest import Connection, run
from tests.cluster.test_kafka import streaming

pytestmark = pytest.mark.cluster

SEEDS = {f"seed-{number:06d}" for number in range(1, 101)}
PARTITIONS = 3
WAIT_SECONDS = 60
# 원천 테이블과 기본 키, 그리고 키만 넘기면 한 행을 넣는 문장. 세 테이블 모두 status 컬럼이 있다.
KEYS = {"products": "product_id", "customers": "customer_id", "orders": "order_id"}
TABLES = tuple(KEYS)
INSERTS = {
    "products": "INSERT INTO public.products VALUES (%s, 'n', 'c', 1, 'ON_SALE', now())",
    "customers": "INSERT INTO public.customers VALUES (%s, 'BASIC', 'seoul', 'ACTIVE', now())",
    "orders": "INSERT INTO public.orders VALUES (%s, 'c', 'p', 1, 1, 'CREATED', now(), now())",
}
each_table = pytest.mark.parametrize("table", TABLES)


def topic(table: str) -> str:
    return f"commerce.cdc.{table}.v1"


def touch(table: str) -> sql.Composed:
    """그 키의 행의 상태를 바꾸는 문장."""
    return sql.SQL("UPDATE public.{} SET status = %s WHERE {} = %s").format(
        sql.Identifier(table), sql.Identifier(KEYS[table])
    )


def remove(table: str) -> sql.Composed:
    return sql.SQL("DELETE FROM public.{} WHERE {} = %s").format(
        sql.Identifier(table), sql.Identifier(KEYS[table])
    )


def connect(connection: Connection, role: str, **overrides: Any) -> psycopg.Connection[Any]:
    host, port, name = connection.commerce_db
    settings: dict[str, Any] = {
        "host": host,
        "port": port,
        "dbname": name,
        "user": role,
        "password": connection.commerce_db_passwords[role],
        "sslmode": "verify-full",
        "sslrootcert": connection.local_ca,
        "connect_timeout": 10,
        "autocommit": True,
    }
    return psycopg.connect(**{**settings, **overrides})


@pytest.fixture
def loadgen_db(connection: Connection) -> Iterator[psycopg.Connection[Any]]:
    with connect(connection, "loadgen") as db:
        yield db


def read_keys(
    connection: Connection, table: str, wanted: str | None = None
) -> list[tuple[str, int, int]]:
    """테이블의 토픽을 끝까지 읽어 (키, 파티션, 오프셋)을 돌려준다. wanted를 주면 그 키만 모은다."""
    consumer = Consumer(
        {
            **streaming(connection),
            "group.id": f"streaming-test-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            # localhost가 IPv6로 먼저 풀리면 첫 연결이 거부되고, 끝 위치 조회가 그 실패로 끝난다.
            "broker.address.family": "v4",
        }
    )
    found: list[tuple[str, int, int]] = []
    try:
        partitions = [TopicPartition(topic(table), p, OFFSET_BEGINNING) for p in range(PARTITIONS)]
        ends = {p.partition: consumer.get_watermark_offsets(p, timeout=10)[1] for p in partitions}
        consumer.assign(partitions)
        positions = dict.fromkeys(ends, 0)
        deadline = time.monotonic() + WAIT_SECONDS
        while any(positions[p] < ends[p] for p in ends) and time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None or message.error() is not None:
                continue
            partition, offset, raw = message.partition(), message.offset(), message.key()
            assert partition is not None
            assert offset is not None
            assert raw is not None
            positions[partition] = offset + 1
            key = raw.decode()
            if wanted is None or key == wanted:
                found.append((key, partition, offset))
    finally:
        consumer.close()
    return found


def test_cdc_r1_plaintext_connection_is_rejected(connection: Connection) -> None:
    """[CDC-R1] 원천 DB에 TLS 없이 접속하면 거부된다."""
    with pytest.raises(psycopg.OperationalError):
        connect(connection, "e2e", sslmode="disable", sslrootcert=None)


def test_cdc_r1_wrong_password_is_rejected(connection: Connection) -> None:
    """[CDC-R1] 틀린 비밀번호로 접속하면 거부된다."""
    with pytest.raises(psycopg.OperationalError):
        connect(connection, "e2e", password="wrong-" + uuid.uuid4().hex)


def test_cdc_r1_server_certificate_is_issued_by_the_local_ca(connection: Connection) -> None:
    """[CDC-R1] 서버 인증서를 로컬 CA와 이름(localhost)으로 확인하고 TLS로 접속한다."""
    with connect(connection, "e2e") as db:
        encrypted = db.execute("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()")

        assert encrypted.fetchone() == (True,)


@each_table
def test_cdc_r2_e2e_reads_but_cannot_write(connection: Connection, table: str) -> None:
    """[CDC-R2] e2e 계정은 원천 테이블을 읽기만 한다. 넣기와 지우기는 권한 오류다."""
    count = sql.SQL("SELECT count(*) FROM public.{}").format(sql.Identifier(table))
    with connect(connection, "e2e") as db:
        assert db.execute(count).fetchone() is not None
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            db.execute(INSERTS[table], (f"not-allowed-{uuid.uuid4().hex[:8]}",))
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            db.execute(remove(table), ("no-such-row",))


def test_cdc_r2_loadgen_cannot_create_tables(loadgen_db: psycopg.Connection[Any]) -> None:
    """[CDC-R2] loadgen 계정은 원천 테이블 셋 밖의 테이블을 만들지 못한다."""
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        loadgen_db.execute("CREATE TABLE public.not_allowed (id int)")


@each_table
def test_cdc_r2_connector_account_cannot_write(connection: Connection, table: str) -> None:
    """[CDC-R2] 커넥터 계정은 원천 테이블에 쓰지 못한다."""
    with connect(connection, "debezium") as db:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            db.execute(INSERTS[table], (f"not-allowed-{uuid.uuid4().hex[:8]}",))
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            db.execute(remove(table), ("no-such-row",))


@pytest.mark.jobs
def test_cdc_r4_connector_is_running() -> None:
    """[CDC-R4] 선언한 커넥터와 그 태스크가 실행 상태다."""
    target = ("--namespace", "kafka", "kafkaconnector", "commerce")
    status = json.loads(
        run("kubectl", "get", *target, "--output", "jsonpath={.status.connectorStatus}").stdout
    )

    assert status["connector"]["state"] == "RUNNING"
    assert [task["state"] for task in status["tasks"]] == ["RUNNING"]


@pytest.mark.jobs
def test_cdc_r4_connector_registered_no_schema(connection: Connection) -> None:
    """[CDC-R4] 커넥터가 변경을 보낸 뒤에도 레지스트리에는 contracts가 등록한 버전 하나씩만 있다."""
    expected = sorted(f"{topic(table)}-value" for table in TABLES)
    with httpx.Client(
        base_url=connection.registry_url,
        auth=(connection.registry_user, connection.registry_password),
        verify=connection.local_ca,
        # 기본 5초로는 노드가 바쁠 때 응답을 못 받는다. 레지스트리의 다른 테스트와 같은 15초를 준다.
        timeout=15,
    ) as registry:
        versions = [registry.get(f"/subjects/{subject}/versions").json() for subject in expected]
        subjects = registry.get("/subjects")

    assert versions == [[1], [1], [1]]
    # 커넥터가 키나 다른 이름(Debezium 기본값 commerce.public.<테이블>)으로 스키마를 올리지 않았다.
    assert sorted(s for s in subjects.json() if "cdc" in s or "public" in s) == expected


@pytest.mark.jobs
@each_table
def test_cdc_r5_rows_that_existed_before_the_connector_are_in_the_topic(
    connection: Connection, table: str
) -> None:
    """[CDC-R5] 커넥터가 뜨기 전에 있던 100건이 한 행에 한 건씩 그 테이블의 토픽에 있다."""
    keys = [key for key, _partition, _offset in read_keys(connection, table) if key in SEEDS]

    assert set(keys) == SEEDS
    assert len(keys) == len(SEEDS)


@pytest.mark.jobs
@each_table
def test_cdc_r6_changes_to_one_row_arrive_in_commit_order(
    connection: Connection, loadgen_db: psycopg.Connection[Any], table: str
) -> None:
    """[CDC-R6] 한 행의 삽입, 수정 2회, 삭제가 그 토픽의 같은 파티션에 그 순서로 4건 들어온다."""
    key = f"cluster-test-{uuid.uuid4().hex[:12]}"
    loadgen_db.execute(INSERTS[table], (key,))
    loadgen_db.execute(touch(table), ("FIRST", key))
    loadgen_db.execute(touch(table), ("SECOND", key))
    loadgen_db.execute(remove(table), (key,))

    found: list[tuple[str, int, int]] = []
    deadline = time.monotonic() + WAIT_SECONDS
    while len(found) < 4 and time.monotonic() < deadline:
        found = read_keys(connection, table, wanted=key)

    assert len(found) == 4
    assert len({partition for _key, partition, _offset in found}) == 1
    offsets = [offset for _key, _partition, offset in found]
    assert offsets == sorted(offsets)


@pytest.mark.jobs
def test_cdc_r8_cdc_job_is_running() -> None:
    """[CDC-R8] cdc-tables 잡이 실행 중이다."""
    target = ("--namespace", "flink", "flinkdeployment", "cdc-tables")
    state = run("kubectl", "get", *target, "--output", "jsonpath={.status.jobStatus.state}").stdout

    assert state == "RUNNING"
