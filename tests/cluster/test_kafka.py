"""호스트에서 Kafka에 접속해 송수신, 암호화, 인증, 권한, 기록 시각을 검증한다.

INFRA-R5, R11, R12, R13, R18.
"""

import time
import uuid
from typing import Any

import pytest
from confluent_kafka import (
    OFFSET_BEGINNING,
    TIMESTAMP_LOG_APPEND_TIME,
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient

from tests.cluster.conftest import Connection

pytestmark = pytest.mark.cluster

TOPIC = "commerce.behavior.v1"
DLQ_TOPIC = "commerce.behavior.dlq.v1"
DENIED = {KafkaError.TOPIC_AUTHORIZATION_FAILED, KafkaError.GROUP_AUTHORIZATION_FAILED}


def client_config(
    connection: Connection, user: str, password: str, **overrides: str
) -> dict[str, Any]:
    config: dict[str, Any] = {
        "bootstrap.servers": connection.kafka_bootstrap,
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "SCRAM-SHA-512",
        "sasl.username": user,
        "sasl.password": password,
        "ssl.ca.location": connection.kafka_ca,
    }
    return {**config, **overrides}


def loadgen(connection: Connection, **overrides: str) -> dict[str, Any]:
    return client_config(connection, "loadgen", connection.loadgen_password, **overrides)


def streaming(connection: Connection, **overrides: str) -> dict[str, Any]:
    return client_config(connection, "streaming", connection.streaming_password, **overrides)


def produce(config: dict[str, Any], topic: str, value: bytes) -> KafkaError | None:
    """메시지 1건을 보내고 전달 오류를 돌려준다. 전달됐으면 None."""
    outcome: list[KafkaError | None] = []
    producer = Producer({**config, "message.timeout.ms": 15000})
    producer.produce(
        topic, key=b"user-1", value=value, on_delivery=lambda err, _msg: outcome.append(err)
    )
    producer.flush(20)
    assert outcome, "전달 결과를 받지 못했다"
    return outcome[0]


def consume(config: dict[str, Any], wanted: bytes, seconds: float = 30) -> tuple[bool, set[int]]:
    """wanted를 받았는지와, 그동안 받은 오류 코드를 돌려준다."""
    errors: set[int] = set()
    group = f"streaming-test-{uuid.uuid4().hex[:8]}"
    consumer = Consumer(
        {
            **config,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "error_cb": lambda err: errors.add(err.code()),
        }
    )
    try:
        consumer.subscribe([TOPIC])
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            error = message.error()
            if error is not None:
                errors.add(error.code())
                if errors & DENIED:
                    break
            elif message.value() == wanted:
                return True, errors
        return False, errors
    finally:
        consumer.close()


def can_connect(config: dict[str, Any]) -> bool:
    try:
        AdminClient(config).list_topics(timeout=10)
    except KafkaException:
        return False
    return True


def test_infra_r5_message_sent_from_host_is_read_back(connection: Connection) -> None:
    """[INFRA-R5] 호스트에서 loadgen으로 보낸 메시지를 streaming으로 읽는다."""
    value = f"r5-{uuid.uuid4().hex}".encode()

    assert produce(loadgen(connection), TOPIC, value) is None
    received, _errors = consume(streaming(connection), value)

    assert received


def test_infra_r11_plaintext_connection_fails(connection: Connection) -> None:
    """[INFRA-R11] 평문 접속은 실패한다."""
    assert can_connect(loadgen(connection))

    assert not can_connect(loadgen(connection, **{"security.protocol": "SASL_PLAINTEXT"}))


def test_infra_r11_untrusted_ca_connection_fails(connection: Connection) -> None:
    """[INFRA-R11] Kafka의 CA를 신뢰하지 않는 클라이언트의 접속은 실패한다."""
    other_ca = {"ssl.ca.location": connection.local_ca}

    assert not can_connect(loadgen(connection, **other_ca))


def test_infra_r12_wrong_or_missing_credentials_are_rejected(connection: Connection) -> None:
    """[INFRA-R12] 자격 증명이 틀리거나 없으면 거부된다."""
    wrong = client_config(connection, "loadgen", "wrong-password")
    missing = {
        "bootstrap.servers": connection.kafka_bootstrap,
        "security.protocol": "SSL",
        "ssl.ca.location": connection.kafka_ca,
    }

    assert not can_connect(wrong)
    assert not can_connect(missing)


def test_infra_r13_loadgen_can_write_but_not_read(connection: Connection) -> None:
    """[INFRA-R13] loadgen은 토픽에 쓸 수 있지만 읽을 수 없다."""
    value = f"r13-{uuid.uuid4().hex}".encode()
    assert produce(loadgen(connection), TOPIC, value) is None

    received, errors = consume(loadgen(connection), value, seconds=20)

    assert not received
    assert errors & DENIED


def test_infra_r13_streaming_can_read_but_not_write(connection: Connection) -> None:
    """[INFRA-R13] streaming은 토픽을 읽을 수 있지만 쓸 수 없다."""
    error = produce(streaming(connection), TOPIC, b"r13-denied")

    assert error is not None
    assert error.code() == KafkaError.TOPIC_AUTHORIZATION_FAILED


@pytest.mark.parametrize("user", ["loadgen", "streaming"])
def test_infra_r13_undeclared_topic_is_not_accessible(connection: Connection, user: str) -> None:
    """[INFRA-R13] 선언에 없는 토픽에는 접근할 수 없다."""
    config = loadgen(connection) if user == "loadgen" else streaming(connection)

    error = produce(config, "undeclared.topic.v1", b"r13-undeclared")

    assert error is not None


def read_quarantine(config: dict[str, Any], wanted: bytes, seconds: float = 30) -> bool:
    """격리 토픽의 파티션을 직접 지정해 처음부터 읽고 wanted가 있는지 돌려준다."""
    consumer = Consumer({**config, "group.id": "unused", "enable.auto.commit": False})
    try:
        partitions = consumer.list_topics(DLQ_TOPIC, timeout=10).topics[DLQ_TOPIC].partitions
        consumer.assign(
            [TopicPartition(DLQ_TOPIC, number, OFFSET_BEGINNING) for number in partitions]
        )
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error() is not None:
                return False
            if message.value() == wanted:
                return True
        return False
    finally:
        consumer.close()


def test_infra_r13_quarantine_topic_is_written_by_streaming_and_read_by_e2e(
    connection: Connection,
) -> None:
    """[INFRA-R13] 격리 토픽에는 streaming만 쓸 수 있고 e2e만 읽을 수 있다."""
    value = f"r13-dlq-{uuid.uuid4().hex}".encode()
    e2e = client_config(connection, "e2e", connection.e2e_password)

    assert produce(streaming(connection), DLQ_TOPIC, value) is None
    refused_loadgen = produce(loadgen(connection), DLQ_TOPIC, value)
    refused_e2e = produce(e2e, DLQ_TOPIC, value)

    assert refused_loadgen is not None
    assert refused_loadgen.code() == KafkaError.TOPIC_AUTHORIZATION_FAILED
    assert refused_e2e is not None
    assert refused_e2e.code() == KafkaError.TOPIC_AUTHORIZATION_FAILED
    assert read_quarantine(e2e, value)
    assert not read_quarantine(loadgen(connection), value, seconds=10)


def test_infra_r18_broker_stamps_the_time_it_received_the_message(connection: Connection) -> None:
    """[INFRA-R18] 생산자가 과거 시각을 붙여 보내도 기록 시각은 브로커가 받은 시각이다."""
    value = f"r18-{uuid.uuid4().hex}".encode()
    sent_at_ms = int(time.time() * 1000)
    outcome: list[KafkaError | None] = []
    producer = Producer({**loadgen(connection), "message.timeout.ms": 15000})
    # 하루 전 시각을 붙여 보낸다.
    producer.produce(
        TOPIC,
        key=b"user-1",
        value=value,
        timestamp=sent_at_ms - 86_400_000,
        on_delivery=lambda err, _msg: outcome.append(err),
    )
    producer.flush(20)
    assert outcome == [None]

    consumer = Consumer(
        {
            **streaming(connection),
            "group.id": f"streaming-test-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
        }
    )
    recorded: tuple[int, int] | None = None
    try:
        consumer.subscribe([TOPIC])
        deadline = time.monotonic() + 30
        while recorded is None and time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is not None and message.error() is None and message.value() == value:
                recorded = message.timestamp()
    finally:
        consumer.close()

    assert recorded is not None
    kind, recorded_ms = recorded
    assert kind == TIMESTAMP_LOG_APPEND_TIME
    # 브로커와 이 장비의 시계 차이를 1분까지 봐준다.
    assert abs(recorded_ms - sent_at_ms) < 60_000
