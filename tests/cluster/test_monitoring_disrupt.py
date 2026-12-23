"""Pod를 지워 경보의 발화와 지표의 보존을 검증한다(OBS-R7, R8). 손으로만 돌린다.

    uv run pytest -m disrupt    # 잡 셋까지 전부 준비된 클러스터에서 시작한다(약 10분)

gold 잡의 JobManager를 2분 넘게 내려 두고, 수집기 Pod를 한 번 지운다. 끝나면 둘 다 돌아와 있다.
"""

import time
from typing import Any

import httpx
import pytest

from tests.cluster.conftest import Connection, run
from tests.cluster.test_monitoring import PROMETHEUS, grafana, query

pytestmark = pytest.mark.disrupt

KUBECONFIG = {"KUBECONFIG": ".local/kubeconfig"}
SCRAPE_SECONDS = 15
POLL_SECONDS = 5
FIRING_WAIT_SECONDS = 6 * 60
READY_WAIT_SECONDS = 5 * 60


def pod_ready(namespace: str, selector: str) -> bool:
    listed = run(
        "kubectl", "get", "pods", "--namespace", namespace, "--selector", selector,
        "--output", "jsonpath={.items[*].status.containerStatuses[*].ready}",
        env=KUBECONFIG,
    )  # fmt: skip
    ready = listed.stdout.split()
    return listed.returncode == 0 and bool(ready) and all(r == "true" for r in ready)


def delete_pods(namespace: str, selector: str) -> None:
    deleted = run(
        "kubectl", "delete", "pods", "--namespace", namespace, "--selector", selector,
        "--grace-period=0", "--force", "--wait=false",
        env=KUBECONFIG,
    )  # fmt: skip
    assert deleted.returncode == 0, deleted.stderr


def wait_until(what: str, done: Any, seconds: float) -> None:
    deadline = time.monotonic() + seconds
    while not done():
        assert time.monotonic() < deadline, f"{seconds}초 안에 {what} 않았다"
        time.sleep(POLL_SECONDS)


@pytest.mark.jobs
def test_obs_r7_alert_fires_when_a_job_stays_down(connection: Connection) -> None:
    """[OBS-R7] 잡 하나가 2분 넘게 실행 중이 아니면 그 잡의 경보가 발화한다."""
    job = "gold-behavior"
    selector = f"app={job},component=jobmanager"

    def firing() -> bool:
        # JobManager가 다시 뜨면 잡이 돌아오므로 발화할 때까지 계속 지운다.
        delete_pods("flink", selector)
        alerts = query(connection, f'ALERTS{{alertname="StreamingJobNotRunning",app="{job}"}}')
        return any(item["metric"]["alertstate"] == "firing" for item in alerts)

    try:
        wait_until("경보가 발화하지", firing, FIRING_WAIT_SECONDS)
    finally:
        wait_until(
            "JobManager가 돌아오지", lambda: pod_ready("flink", selector), READY_WAIT_SECONDS
        )
    running = f'flink_jobmanager_numRunningJobs{{app="{job}"}} >= 1'
    wait_until("잡이 다시 돌지", lambda: bool(query(connection, running)), READY_WAIT_SECONDS)


def test_obs_r8_metrics_survive_a_collector_restart(connection: Connection) -> None:
    """[OBS-R8] 수집기 Pod를 다시 만든 뒤에도 그 전 시각의 지표가 조회된다."""
    selector = "app.kubernetes.io/name=prometheus"
    before = time.time() - 2 * SCRAPE_SECONDS
    assert query(connection, 'up{job="kubelet"}', at=before), "지우기 전 시각의 지표가 없다"

    delete_pods("monitoring", selector)
    time.sleep(POLL_SECONDS)
    wait_until("수집기가 돌아오지", lambda: pod_ready("monitoring", selector), READY_WAIT_SECONDS)

    def answered() -> bool:
        response = grafana(connection, f"{PROMETHEUS}/query", query='up{job="kubelet"}')
        return response.status_code == httpx.codes.OK

    wait_until("조회 API가 대답하지", answered, READY_WAIT_SECONDS)
    assert query(connection, 'up{job="kubelet"}', at=before)
