"""호스트에서 S3 API로 읽기·쓰기, 암호화, 인증을 검증한다(INFRA-R7, R11, R12)."""

import uuid
from typing import Any

import boto3
import pytest
from botocore import UNSIGNED
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from tests.cluster.conftest import Connection

pytestmark = pytest.mark.cluster


def s3_client(connection: Connection, **overrides: Any) -> Any:
    options: dict[str, Any] = {
        "endpoint_url": connection.s3_endpoint,
        "aws_access_key_id": connection.s3_access_key,
        "aws_secret_access_key": connection.s3_secret_key,
        "region_name": "us-east-1",
        "verify": connection.local_ca,
        "config": Config(
            s3={"addressing_style": "path"},
            retries={"max_attempts": 1},
            connect_timeout=5,
            read_timeout=10,
        ),
    }
    return boto3.client("s3", **{**options, **overrides})


def test_infra_r7_object_written_from_host_is_read_back(connection: Connection) -> None:
    """[INFRA-R7] 호스트에서 버킷을 만들고 객체를 올린 뒤 내려받은 내용이 같다."""
    s3 = s3_client(connection)
    bucket = f"test-{uuid.uuid4().hex[:12]}"
    body = uuid.uuid4().bytes
    s3.create_bucket(Bucket=bucket)
    try:
        s3.put_object(Bucket=bucket, Key="check/object.bin", Body=body)

        downloaded = s3.get_object(Bucket=bucket, Key="check/object.bin")["Body"].read()

        assert downloaded == body
    finally:
        s3.delete_object(Bucket=bucket, Key="check/object.bin")
        s3.delete_bucket(Bucket=bucket)


def test_infra_r11_plaintext_request_fails(connection: Connection) -> None:
    """[INFRA-R11] 평문(HTTP) 요청은 실패한다."""
    plain = connection.s3_endpoint.replace("https://", "http://")

    with pytest.raises((BotoCoreError, ClientError)):
        s3_client(connection, endpoint_url=plain).list_buckets()


def test_infra_r11_untrusted_ca_request_fails(connection: Connection) -> None:
    """[INFRA-R11] 로컬 CA를 신뢰하지 않는 클라이언트의 요청은 실패한다."""
    with pytest.raises(BotoCoreError):
        s3_client(connection, verify=connection.kafka_ca).list_buckets()


def test_infra_r12_wrong_secret_key_is_rejected(connection: Connection) -> None:
    """[INFRA-R12] 틀린 비밀 키로 한 요청은 거부된다."""
    with pytest.raises(ClientError) as raised:
        s3_client(connection, aws_secret_access_key="wrong-secret-key").list_buckets()  # noqa: S106

    assert raised.value.response["ResponseMetadata"]["HTTPStatusCode"] == 403


def test_infra_r12_anonymous_request_is_rejected(connection: Connection) -> None:
    """[INFRA-R12] 자격 증명 없는 요청은 거부된다."""
    anonymous = Config(signature_version=UNSIGNED, s3={"addressing_style": "path"})

    with pytest.raises(ClientError) as raised:
        s3_client(connection, config=anonymous).list_buckets()

    assert raised.value.response["ResponseMetadata"]["HTTPStatusCode"] == 403


def as_identity(connection: Connection, keys: tuple[str, str]) -> Any:
    return s3_client(connection, aws_access_key_id=keys[0], aws_secret_access_key=keys[1])


def status_of(error: pytest.ExceptionInfo[ClientError]) -> int:
    return int(error.value.response["ResponseMetadata"]["HTTPStatusCode"])


@pytest.mark.parametrize("bucket", ["lakehouse", "flink-state"])
def test_infra_r17_streaming_reads_and_writes_its_buckets(
    connection: Connection, bucket: str
) -> None:
    """[INFRA-R17] 스트리밍 잡의 키는 자기 버킷에 쓰고 읽을 수 있다."""
    s3 = as_identity(connection, connection.s3_streaming)
    key = f"check/{uuid.uuid4().hex}"
    body = uuid.uuid4().bytes
    try:
        s3.put_object(Bucket=bucket, Key=key, Body=body)

        assert s3.get_object(Bucket=bucket, Key=key)["Body"].read() == body
    finally:
        s3_client(connection).delete_object(Bucket=bucket, Key=key)


def test_infra_r17_streaming_cannot_touch_other_buckets(connection: Connection) -> None:
    """[INFRA-R17] 스트리밍 잡의 키로 허용되지 않은 버킷에는 쓰지도 읽지도 못한다."""
    admin = s3_client(connection)
    bucket = f"test-{uuid.uuid4().hex[:12]}"
    admin.create_bucket(Bucket=bucket)
    admin.put_object(Bucket=bucket, Key="object", Body=b"other")
    s3 = as_identity(connection, connection.s3_streaming)
    try:
        with pytest.raises(ClientError) as on_read:
            s3.get_object(Bucket=bucket, Key="object")
        with pytest.raises(ClientError) as on_write:
            s3.put_object(Bucket=bucket, Key="written", Body=b"x")

        assert status_of(on_read) == 403
        assert status_of(on_write) == 403
    finally:
        admin.delete_object(Bucket=bucket, Key="object")
        admin.delete_bucket(Bucket=bucket)


def test_infra_r17_e2e_reads_but_cannot_write(connection: Connection) -> None:
    """[INFRA-R17] 검증용 키는 lakehouse를 읽을 수 있지만 쓸 수 없다."""
    admin = s3_client(connection)
    key = f"check/{uuid.uuid4().hex}"
    admin.put_object(Bucket="lakehouse", Key=key, Body=b"readable")
    s3 = as_identity(connection, connection.s3_e2e)
    try:
        assert s3.get_object(Bucket="lakehouse", Key=key)["Body"].read() == b"readable"
        with pytest.raises(ClientError) as on_write:
            s3.put_object(Bucket="lakehouse", Key=f"{key}-denied", Body=b"x")

        assert status_of(on_write) == 403
    finally:
        admin.delete_object(Bucket="lakehouse", Key=key)
