"""호스트에서 지표를 조회해 수집, 접속 조건, 대시보드, 경보 규칙을 검증한다(OBS-R1~R10).

수집기(Prometheus)는 호스트에 열지 않는다. 조회 화면(Grafana)의 데이터 소스 대리 API를 거쳐 부른다.
Pod를 지우는 검사는 tests/cluster/test_monitoring_disrupt.py에 있다.
"""

from typing import Any

import httpx
import pytest

from tests.cluster.conftest import Connection

pytestmark = pytest.mark.cluster

PROMETHEUS = "/api/datasources/proxy/uid/prometheus/api/v1"
JOBS = ("bronze-behavior", "silver-behavior", "gold-behavior", "cdc-tables")
# 플랫폼 구성 요소가 뜨는 네임스페이스. 컨테이너 지표가 이 전부에서 나와야 한다.
NAMESPACES = {"flink", "kafka", "storage", "catalog", "clickhouse", "argocd", "monitoring"}

Series = list[dict[str, Any]]


def grafana(connection: Connection, path: str, **params: str) -> httpx.Response:
    return httpx.get(
        connection.grafana_url + path,
        params=params,
        auth=("admin", connection.grafana_admin_password),
        verify=connection.local_ca,
        timeout=15,
    )


def query(connection: Connection, expression: str, at: float | None = None) -> Series:
    """PromQL 한 줄의 결과(시계열 목록)."""
    params = {"query": expression} | ({} if at is None else {"time": f"{at:.0f}"})
    response = grafana(connection, f"{PROMETHEUS}/query", **params)
    assert response.status_code == httpx.codes.OK, response.text
    result: Series = response.json()["data"]["result"]
    return result


def values(series: Series, label: str) -> set[str]:
    return {item["metric"][label] for item in series if label in item["metric"]}


def number(series: Series) -> float:
    assert len(series) == 1, series
    return float(series[0]["value"][1])


def test_obs_r1_every_declared_target_is_up(connection: Connection) -> None:
    """[OBS-R1] Kafka Exporter, kubelet(cAdvisor), kube-state-metrics 수집 대상이 모두 살아 있다."""
    targets = query(connection, "up")
    down = [item["metric"] for item in targets if item["value"][1] != "1"]
    jobs = values(targets, "job")

    assert down == []
    assert {"monitoring/kafka-exporter", "kubelet", "kube-state-metrics"} <= jobs


@pytest.mark.jobs
def test_obs_r2_every_streaming_job_reports_throughput_backpressure_and_checkpoints(
    connection: Connection,
) -> None:
    """[OBS-R2] 잡마다 처리량, 역압, 체크포인트, 재시작 지표가 나오고 체크포인트 수가 늘어난다."""
    wanted = {
        "flink_taskmanager_job_task_numRecordsInPerSecond",
        "flink_taskmanager_job_task_numRecordsOutPerSecond",
        "flink_taskmanager_job_task_backPressuredTimeMsPerSecond",
        "flink_jobmanager_job_lastCheckpointDuration",
        "flink_jobmanager_job_numberOfFailedCheckpoints",
        "flink_jobmanager_job_numRestarts",
    }
    up = query(connection, 'up{job="monitoring/streaming-jobs"}')

    assert {(m["metric"]["app"], m["metric"]["component"]) for m in up} == {
        (job, role) for job in JOBS for role in ("jobmanager", "taskmanager")
    }
    for name in sorted(wanted):
        assert values(query(connection, name), "app") == set(JOBS), name
    completed = "flink_jobmanager_job_numberOfCompletedCheckpoints"
    # 체크포인트 주기(10초)와 수집 주기(15초)를 넉넉히 넘는 1분 동안 늘어난 수를 본다.
    grown = query(connection, f"sum by (app) (increase({completed}[1m])) > 0")
    assert values(grown, "app") == set(JOBS)


@pytest.mark.jobs
def test_obs_r3_consumer_lag_and_topic_inflow_are_reported(connection: Connection) -> None:
    """[OBS-R3] `streaming-*` 그룹의 파티션별 밀린 건수와 토픽의 오프셋이 조회된다."""
    lag = query(connection, "kafka_consumergroup_lag")
    offsets = query(
        connection, 'kafka_topic_partition_current_offset{topic="commerce.behavior.v1"}'
    )

    groups = values(lag, "consumergroup")
    assert groups, "컨슈머 그룹의 lag 지표가 없다"
    assert all(group.startswith("streaming-") for group in groups)
    assert values(lag, "partition")
    # 토픽 선언의 파티션 수(6)만큼 나온다. 초당 유입 건수는 이 값의 변화율이다.
    assert len(values(offsets, "partition")) == 6


def test_obs_r4_cpu_throttling_memory_and_restarts_are_reported_per_container(
    connection: Connection,
) -> None:
    """[OBS-R4] 모든 네임스페이스의 컨테이너에 CPU, 쓰로틀링, 메모리, 재시작 지표가 있다."""
    for name in (
        "container_cpu_usage_seconds_total",
        "container_cpu_cfs_throttled_seconds_total",
        "container_memory_working_set_bytes",
        "kube_pod_container_status_restarts_total",
    ):
        found = query(connection, f'count by (namespace) ({name}{{container!=""}})')
        assert values(found, "namespace") >= NAMESPACES, name


def test_obs_r5_plain_http_and_missing_login_are_rejected(connection: Connection) -> None:
    """[OBS-R5] 조회 화면과 조회 API는 평문 접속을 받지 않고, 로그인 없이는 401을 준다."""
    api = connection.grafana_url + f"{PROMETHEUS}/query"

    try:
        plain = httpx.get(api.replace("https://", "http://"), params={"query": "up"}, timeout=10)
    except httpx.TransportError:
        plain = None
    # 연결이 끊기거나, 서버가 평문 요청임을 알리는 400을 준다. 어느 쪽이든 내용은 주지 않는다.
    assert plain is None or plain.status_code == httpx.codes.BAD_REQUEST, plain
    for auth in (None, ("admin", "wrong-password")):
        response = httpx.get(
            api, params={"query": "up"}, auth=auth, verify=connection.local_ca, timeout=10
        )
        assert response.status_code == httpx.codes.UNAUTHORIZED, auth
    assert grafana(connection, f"{PROMETHEUS}/query", query="up").status_code == httpx.codes.OK


def test_obs_r6_two_dashboards_are_provisioned_and_cannot_be_saved(connection: Connection) -> None:
    """[OBS-R6] 대시보드 두 장이 있고, 화면(API)에서 고쳐 저장하려 하면 거부된다."""
    found = grafana(connection, "/api/search", tag="tidelake").json()
    uids = {item["uid"] for item in found}
    board = grafana(connection, "/api/dashboards/uid/tidelake-pipeline").json()

    saved = httpx.post(
        connection.grafana_url + "/api/dashboards/db",
        json={"dashboard": board["dashboard"] | {"title": "바꾼 제목"}, "overwrite": True},
        auth=("admin", connection.grafana_admin_password),
        verify=connection.local_ca,
        timeout=15,
    )

    assert uids == {"tidelake-pipeline", "tidelake-resources"}
    assert board["meta"]["provisioned"] is True
    assert saved.status_code == httpx.codes.BAD_REQUEST, saved.text


def alert_states(connection: Connection) -> dict[str, set[str]]:
    """규칙 이름별 상태(inactive, pending, firing)의 집합."""
    response = grafana(connection, f"{PROMETHEUS}/rules", type="alert")
    assert response.status_code == httpx.codes.OK, response.text
    states: dict[str, set[str]] = {}
    for group in response.json()["data"]["groups"]:
        for rule in group["rules"]:
            states.setdefault(rule["name"], set()).add(rule["state"])
    return states


@pytest.mark.jobs
def test_obs_r7_alert_rules_are_loaded_and_quiet_while_jobs_run(connection: Connection) -> None:
    """[OBS-R7] 규칙 셋의 상태가 조회되고, 잡이 다 도는 동안에는 잡 경보가 울리지 않는다."""
    states = alert_states(connection)

    assert set(states) == {
        "StreamingJobNotRunning",
        "CheckpointsFailing",
        "ConsumerLagNotShrinking",
        "CdcConnectorNotRunning",
        "ReplicationSlotWalRetained",
    }
    assert states["StreamingJobNotRunning"] == {"inactive"}


@pytest.mark.jobs
def test_obs_r9_connector_and_task_status_are_reported(connection: Connection) -> None:
    """[OBS-R9] 커넥터 commerce와 그 태스크의 상태 지표가 조회되고, 도는 동안에는 running이다."""
    connector = query(connection, 'kafka_connect_connector_status{connector="commerce"}')
    tasks = query(connection, 'kafka_connect_connector_task_status{connector="commerce"}')
    up = query(connection, 'up{job="monitoring/cdc-connect"}')

    assert values(connector, "status") == {"running"}
    assert values(tasks, "status") == {"running"}
    assert [item["value"][1] for item in up] == ["1"]


def test_obs_r10_slot_wal_and_activity_are_reported_over_tls(connection: Connection) -> None:
    """[OBS-R10] 슬롯 debezium_commerce의 붙잡은 WAL과 활성 여부가 조회되고, 수집은 HTTPS로 한다."""
    retained = query(
        connection, 'cnpg_pg_replication_slots_pg_wal_lsn_diff{slot_name="debezium_commerce"}'
    )
    active = query(connection, 'cnpg_pg_replication_slots_active{slot_name="debezium_commerce"}')
    response = grafana(connection, f"{PROMETHEUS}/targets", state="active")
    assert response.status_code == httpx.codes.OK, response.text
    targets = [
        target
        for target in response.json()["data"]["activeTargets"]
        if target["labels"].get("job") == "monitoring/commerce-db"
    ]

    assert number(retained) >= 0
    assert len(active) == 1
    assert targets
    assert all(target["health"] == "up" for target in targets), targets
    assert all(target["scrapeUrl"].startswith("https://") for target in targets)
