"""배치 잡 계정 batch로 카탈로그와 오브젝트 스토리지에 붙어 암호화, 인증, 권한을 본다(BATCH-R18).

선언은 tests/static/test_batch_account.py가 본다. 테이블은 스트리밍 계정이 만들고 지운다.
"""

import uuid
from collections.abc import Iterator

import httpx
import pytest
from botocore.exceptions import BotoCoreError, ClientError

from tests.cluster.conftest import Connection
from tests.cluster.test_catalog import catalog_uri, credential, session, token_request
from tests.cluster.test_object_storage import as_identity, s3_client, status_of

pytestmark = pytest.mark.cluster

FORBIDDEN = 403
NOT_FOUND = 404
# 검사용 테이블의 최소 스키마(Iceberg REST의 형식).
SCHEMA = {
    "type": "struct",
    "schema-id": 0,
    "fields": [{"id": 1, "name": "id", "required": True, "type": "long"}],
}


@pytest.fixture
def table(connection: Connection) -> Iterator[tuple[str, str]]:
    """스트리밍 계정으로 네임스페이스와 테이블 하나를 만들고, 끝나면 지운다."""
    namespace = f"test_{uuid.uuid4().hex[:10]}"
    name = "events"
    with session(connection, "streaming") as writer:
        created = writer.post("/namespaces", json={"namespace": [namespace]})
        assert created.status_code == 200, created.text
        try:
            made = writer.post(
                f"/namespaces/{namespace}/tables", json={"name": name, "schema": SCHEMA}
            )
            assert made.status_code == 200, made.text
            yield namespace, name
        finally:
            writer.delete(
                f"/namespaces/{namespace}/tables/{name}", params={"purgeRequested": "true"}
            )
            writer.delete(f"/namespaces/{namespace}")


def test_batch_r18_catalog_plaintext_request_fails(connection: Connection) -> None:
    """[BATCH-R18] batch 계정의 평문(HTTP) 토큰 요청은 실패한다."""
    plain = catalog_uri().replace("https://", "http://")

    try:
        response = token_request(connection.local_ca, credential("batch"), uri=plain)
    except httpx.TransportError:
        return
    assert response.status_code >= 400
    assert "access_token" not in response.text


def test_batch_r18_catalog_wrong_secret_gets_no_token(connection: Connection) -> None:
    """[BATCH-R18] batch 계정의 틀린 비밀값으로는 토큰을 받지 못한다."""
    client_id, _ = credential("batch")

    response = token_request(connection.local_ca, (client_id, "wrong-secret"))

    assert response.status_code in (400, 401)
    assert "access_token" not in response.text


def test_batch_r18_batch_cannot_create_a_table(
    connection: Connection, table: tuple[str, str]
) -> None:
    """[BATCH-R18] batch 계정으로 테이블을 만드는 요청은 거부된다."""
    namespace, _ = table
    with session(connection, "batch") as batch:
        denied = batch.post(
            f"/namespaces/{namespace}/tables", json={"name": "created_by_batch", "schema": SCHEMA}
        )

    assert denied.status_code == FORBIDDEN, denied.text


def test_batch_r18_batch_cannot_drop_a_table(
    connection: Connection, table: tuple[str, str]
) -> None:
    """[BATCH-R18] batch 계정으로 테이블을 지우는 요청은 거부되고 테이블은 남는다."""
    namespace, name = table
    with session(connection, "batch") as batch:
        denied = batch.delete(f"/namespaces/{namespace}/tables/{name}")
        loaded = batch.get(f"/namespaces/{namespace}/tables/{name}")

    assert denied.status_code == FORBIDDEN, denied.text
    assert loaded.status_code == 200, loaded.text


def test_batch_r18_batch_reads_and_commits_to_an_existing_table(
    connection: Connection, table: tuple[str, str]
) -> None:
    """[BATCH-R18] batch 계정은 있는 테이블을 읽고 메타데이터 변경을 커밋할 수 있다."""
    namespace, name = table
    marker = uuid.uuid4().hex
    with session(connection, "batch") as batch:
        committed = batch.post(
            f"/namespaces/{namespace}/tables/{name}",
            json={
                "requirements": [],
                "updates": [{"action": "set-properties", "updates": {"batch-check": marker}}],
            },
        )
        loaded = batch.get(f"/namespaces/{namespace}/tables/{name}")

    assert committed.status_code == 200, committed.text
    assert loaded.status_code == 200, loaded.text
    assert loaded.json()["metadata"]["properties"]["batch-check"] == marker


def test_batch_r18_s3_plaintext_request_fails(connection: Connection) -> None:
    """[BATCH-R18] batch 키로 한 평문(HTTP) S3 요청은 실패한다."""
    plain = connection.s3_endpoint.replace("https://", "http://")
    keys = connection.s3_batch

    with pytest.raises((BotoCoreError, ClientError)):
        s3_client(
            connection,
            endpoint_url=plain,
            aws_access_key_id=keys[0],
            aws_secret_access_key=keys[1],
        ).list_objects_v2(Bucket="lakehouse", MaxKeys=1)


def test_batch_r18_s3_wrong_secret_key_is_rejected(connection: Connection) -> None:
    """[BATCH-R18] batch의 접근 키에 틀린 비밀 키로 한 요청은 거부된다."""
    s3 = as_identity(connection, (connection.s3_batch[0], "wrong-secret-key"))

    with pytest.raises(ClientError) as raised:
        s3.list_objects_v2(Bucket="lakehouse", MaxKeys=1)

    assert status_of(raised) == FORBIDDEN


def test_batch_r18_batch_reads_writes_and_deletes_in_lakehouse(connection: Connection) -> None:
    """[BATCH-R18] batch 키는 lakehouse에 쓰고, 읽고, 목록을 보고, 지울 수 있다.

    스냅숏 만료와 컴팩션이 더 쓰지 않는 파일을 지우므로 삭제까지 본다.
    """
    s3 = as_identity(connection, connection.s3_batch)
    key = f"check/batch-{uuid.uuid4().hex}"
    body = uuid.uuid4().bytes
    try:
        s3.put_object(Bucket="lakehouse", Key=key, Body=body)
        read = s3.get_object(Bucket="lakehouse", Key=key)["Body"].read()
        listed = s3.list_objects_v2(Bucket="lakehouse", Prefix=key)
        s3.delete_object(Bucket="lakehouse", Key=key)

        assert read == body
        assert [item["Key"] for item in listed.get("Contents", [])] == [key]
        with pytest.raises(ClientError) as gone:
            s3_client(connection).head_object(Bucket="lakehouse", Key=key)
        assert status_of(gone) == NOT_FOUND
    finally:
        s3_client(connection).delete_object(Bucket="lakehouse", Key=key)


def test_batch_r18_batch_cannot_read_flink_state(connection: Connection) -> None:
    """[BATCH-R18] batch 키로 flink-state 버킷의 객체를 읽거나 목록을 보거나 쓰지 못한다."""
    admin = s3_client(connection)
    key = f"check/batch-denied-{uuid.uuid4().hex}"
    admin.put_object(Bucket="flink-state", Key=key, Body=b"state")
    s3 = as_identity(connection, connection.s3_batch)
    try:
        with pytest.raises(ClientError) as on_read:
            s3.get_object(Bucket="flink-state", Key=key)
        with pytest.raises(ClientError) as on_list:
            s3.list_objects_v2(Bucket="flink-state", MaxKeys=1)
        with pytest.raises(ClientError) as on_write:
            s3.put_object(Bucket="flink-state", Key=f"{key}-written", Body=b"x")

        assert status_of(on_read) == FORBIDDEN
        assert status_of(on_list) == FORBIDDEN
        assert status_of(on_write) == FORBIDDEN
    finally:
        admin.delete_object(Bucket="flink-state", Key=key)
