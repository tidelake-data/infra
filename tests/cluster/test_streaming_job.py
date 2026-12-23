"""스트리밍 잡 셋이 선언대로 떠서 도는지 검증한다(INFRA-R16)."""

import time

import pytest

from tests.cluster.conftest import Connection, run
from tests.cluster.test_catalog import session

pytestmark = [pytest.mark.cluster, pytest.mark.jobs]

JOBS = ("bronze-behavior", "silver-behavior", "gold-behavior", "silver-products")
REGISTRY_IMAGE = "localhost:8444/tidelake/streaming:"
# 잡이 뜨면서 만드는 테이블. gold는 계약의 세 테이블이다.
TABLES = {
    "bronze": ["behavior_events"],
    "silver": ["behavior_events"],
    "gold": ["behavior_counts_1m", "product_activity_1m", "session_funnel"],
}


def job_field(job: str, path: str) -> str:
    target = ("--namespace", "flink", "flinkdeployment", job)
    return run("kubectl", "get", *target, "--output", f"jsonpath={{{path}}}").stdout


@pytest.mark.parametrize("job", JOBS)
def test_infra_r16_streaming_job_is_running_the_pinned_image(job: str) -> None:
    """[INFRA-R16] 잡이 실행 중이고, 클러스터의 저장소에서 받은 고정 커밋의 이미지로 돈다."""
    deadline = time.monotonic() + 180
    state = ""
    while time.monotonic() < deadline:
        state = job_field(job, ".status.jobStatus.state")
        if state == "RUNNING":
            break
        time.sleep(5)

    assert state == "RUNNING"
    declared = job_field(job, ".spec.image")
    assert declared.startswith(REGISTRY_IMAGE)
    running = run(
        "kubectl", "--namespace", "flink", "get", "pods",
        "--selector", f"app={job}",
        "--output", "jsonpath={.items[*].spec.containers[0].image}",
    )  # fmt: skip
    assert running.stdout.split(), "잡의 Pod가 없다"
    assert set(running.stdout.split()) == {declared}


@pytest.mark.parametrize(
    ("namespace", "table"),
    [(namespace, table) for namespace, tables in TABLES.items() for table in tables],
)
def test_infra_r16_streaming_account_creates_tables_in_every_layer(
    connection: Connection, namespace: str, table: str
) -> None:
    """[INFRA-R16] 잡의 카탈로그 계정으로 bronze, silver, gold에 테이블이 만들어져 있다."""
    with session(connection, "e2e") as reader:
        found = reader.get(f"/namespaces/{namespace}/tables/{table}")

    assert found.status_code == 200, found.text
