"""스트리밍 잡이 선언대로 떠서 도는지 검증한다(INFRA-R16)."""

import time

import pytest

from tests.cluster.conftest import Connection, run
from tests.cluster.test_catalog import session

pytestmark = pytest.mark.cluster

JOB = ("--namespace", "flink", "flinkdeployment", "bronze-behavior")


def job_field(path: str) -> str:
    return run("kubectl", "get", *JOB, "--output", f"jsonpath={{{path}}}").stdout


def test_infra_r16_streaming_job_is_running_the_pinned_image() -> None:
    """[INFRA-R16] 띄운 뒤 잡이 실행 중이고, 고정한 커밋의 이미지로 돈다."""
    deadline = time.monotonic() + 180
    state = ""
    while time.monotonic() < deadline:
        state = job_field(".status.jobStatus.state")
        if state == "RUNNING":
            break
        time.sleep(5)

    assert state == "RUNNING"
    declared = job_field(".spec.image")
    running = run(
        "kubectl", "--namespace", "flink", "get", "pods",
        "--selector", "app=bronze-behavior",
        "--output", "jsonpath={.items[*].spec.containers[0].image}",
    )  # fmt: skip
    assert running.stdout.split(), "잡의 Pod가 없다"
    assert set(running.stdout.split()) == {declared}


def test_infra_r16_streaming_job_created_the_bronze_table(connection: Connection) -> None:
    """[INFRA-R16] 잡이 뜨면 카탈로그에 bronze.behavior_events 테이블이 있다."""
    with session(connection, "e2e") as reader:
        table = reader.get("/namespaces/bronze/tables/behavior_events")

    assert table.status_code == 200, table.text
    columns = [field["name"] for field in table.json()["metadata"]["schemas"][-1]["fields"]]
    assert columns[:2] == ["event_id", "event_type"]
    assert columns[-3:] == ["kafka_partition", "kafka_offset", "kafka_timestamp"]
