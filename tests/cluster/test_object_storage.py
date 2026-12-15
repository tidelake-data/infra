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
