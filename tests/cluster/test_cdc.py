"""원천 DB와 변경 수집 커넥터가 선언대로 떠서 도는지 검증한다.

CDC-R1, R2, R4, R5, R6, R8, CDCOPS-R4, R6, R9. 커넥터를 멈추는 검사는 test_cdc_outage.py에 있다.
"""

import json
import time
import uuid
from collections.abc import Iterator
from typing import Any

import httpx
import psycopg
import pytest
from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition
from psycopg import sql

from tests.cluster.conftest import Connection, run
from tests.cluster.test_kafka import client_config, loadgen, produce, streaming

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
    # 격리 토픽의 스키마는 contracts가 등록한 것이다(CDCOPS-R1).
    registered = sorted([*expected, "commerce.cdc.dlq.v1-value"])
    assert sorted(s for s in subjects.json() if "cdc" in s or "public" in s) == registered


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


def connector_state() -> dict[str, Any]:
    """커넥터 commerce의 상태(Strimzi가 Connect의 REST 응답을 옮겨 둔 것)."""
    target = ("--namespace", "kafka", "kafkaconnector", "commerce")
    shown = run("kubectl", "get", *target, "--output", "jsonpath={.status.connectorStatus}")
    assert shown.returncode == 0, shown.stderr
    status: dict[str, Any] = json.loads(shown.stdout)
    return status


def fault(connection: Connection) -> dict[str, Any]:
    return client_config(connection, "cdc-fault", connection.cdc_fault_password)


def read_errors(
    config: dict[str, Any], topic_name: str, seconds: float = 15
) -> tuple[int, set[int]]:
    """토픽의 파티션을 직접 지정해 처음부터 읽고, 받은 메시지 수와 오류 코드를 돌려준다."""
    errors: set[int] = set()
    received = 0
    consumer = Consumer(
        {
            **config,
            "group.id": f"cdc-fault-test-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "broker.address.family": "v4",
            "error_cb": lambda err: errors.add(err.code()),
        }
    )
    try:
        partitions = consumer.list_topics(topic_name, timeout=10).topics[topic_name].partitions
        consumer.assign([TopicPartition(topic_name, p, OFFSET_BEGINNING) for p in partitions])
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            error = message.error()
            if error is None:
                received += 1
            else:
                errors.add(error.code())
                if error.code() == KafkaError.TOPIC_AUTHORIZATION_FAILED:
                    break
    finally:
        consumer.close()
    return received, errors


@each_table
def test_cdcops_r4_loadgen_cannot_write_to_the_cdc_topic(
    connection: Connection, table: str
) -> None:
    """[CDCOPS-R4] 이벤트를 보내는 loadgen 계정으로 CDC 토픽에 쓰면 거부된다."""
    error = produce(loadgen(connection), topic(table), b"cdcops-r4-denied")

    assert error is not None
    assert error.code() == KafkaError.TOPIC_AUTHORIZATION_FAILED


def test_cdcops_r4_fault_account_cannot_write_to_the_behavior_topic(connection: Connection) -> None:
    """[CDCOPS-R4] cdc-fault 계정으로 행동 이벤트 토픽에 쓰면 거부된다."""
    error = produce(fault(connection), "commerce.behavior.v1", b"cdcops-r4-denied")

    assert error is not None
    assert error.code() == KafkaError.TOPIC_AUTHORIZATION_FAILED


@each_table
def test_cdcops_r4_fault_account_cannot_read_the_cdc_topic(
    connection: Connection, table: str
) -> None:
    """[CDCOPS-R4] cdc-fault 계정으로 CDC 토픽을 읽으면 거부된다(쓰기만 된다)."""
    received, errors = read_errors(fault(connection), topic(table))

    assert received == 0
    assert KafkaError.TOPIC_AUTHORIZATION_FAILED in errors


def test_cdcops_r9_slot_wal_is_capped_at_1gb(connection: Connection) -> None:
    """[CDCOPS-R9] 원천 DB의 max_slot_wal_keep_size가 1GB다."""
    with connect(connection, "e2e") as db:
        shown = db.execute("SHOW max_slot_wal_keep_size").fetchone()

    assert shown == ("1GB",)


def add_column(table: str, column: str) -> sql.Composed:
    return sql.SQL("ALTER TABLE public.{} ADD COLUMN {} text").format(
        sql.Identifier(table), sql.Identifier(column)
    )


def drop_column(table: str, column: str) -> sql.Composed:
    return sql.SQL("ALTER TABLE public.{} DROP COLUMN IF EXISTS {}").format(
        sql.Identifier(table), sql.Identifier(column)
    )


def test_cdc_r2_only_migrator_changes_table_definitions(connection: Connection) -> None:
    """[CDC-R2] migrator는 ALTER TABLE ... ADD COLUMN에 성공하고, loadgen과 e2e는 실패한다."""
    column = f"cdc_r2_{uuid.uuid4().hex[:8]}"
    with connect(connection, "migrator") as migrator:
        try:
            for role in ("loadgen", "e2e"):
                with (
                    connect(connection, role) as db,
                    pytest.raises(psycopg.errors.InsufficientPrivilege),
                ):
                    db.execute(add_column("products", column))
            migrator.execute(add_column("products", column))
            added = migrator.execute(
                "SELECT count(*) FROM information_schema.columns"
                " WHERE table_name = 'products' AND column_name = %s",
                (column,),
            ).fetchone()
        finally:
            migrator.execute(drop_column("products", column))

    assert added == (1,)


@pytest.mark.jobs
def test_cdcops_r6_columns_outside_the_contract_do_not_stop_the_connector(
    connection: Connection, loadgen_db: psycopg.Connection[Any]
) -> None:
    """[CDCOPS-R6] 원천에 계약에 없는 컬럼을 더하고 지워도 태스크는 실행 중이다.

    그동안의 변경도 토픽에 들어온다.
    """
    column = f"cdcops_r6_{uuid.uuid4().hex[:8]}"
    added_key = f"cluster-test-{uuid.uuid4().hex[:12]}"
    dropped_key = f"cluster-test-{uuid.uuid4().hex[:12]}"
    with connect(connection, "migrator") as migrator:
        try:
            migrator.execute(add_column("products", column))
            # 더한 컬럼은 null 허용이라 계약의 컬럼만 넣어도 된다.
            loadgen_db.execute(INSERTS["products"], (added_key,))
            loadgen_db.execute(touch("products"), ("WITH_EXTRA_COLUMN", added_key))
        finally:
            migrator.execute(drop_column("products", column))
    loadgen_db.execute(INSERTS["products"], (dropped_key,))

    found: list[tuple[str, int, int]] = []
    deadline = time.monotonic() + WAIT_SECONDS
    while time.monotonic() < deadline:
        found = read_keys(connection, "products")
        keys = [key for key, _partition, _offset in found]
        if keys.count(added_key) == 2 and keys.count(dropped_key) == 1:
            break
    keys = [key for key, _partition, _offset in found]
    status = connector_state()

    assert keys.count(added_key) == 2
    assert keys.count(dropped_key) == 1
    assert status["connector"]["state"] == "RUNNING"
    assert [task["state"] for task in status["tasks"]] == ["RUNNING"]
