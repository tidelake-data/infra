"""오브젝트 스토리지가 내려가 있는 동안 뜬 잡이 스스로 실행 중으로 돌아오는지 본다(INFRA-R28).

    uv run pytest -m disrupt    # 잡 셋까지 전부 준비된 클러스터에서 시작한다

S3 관문을 일정 시간 계속 지워 내려 둔 채로 bronze 잡의 JobManager를 다시 띄운다. JobManager는
잡의 파일과 고가용성 상태를 S3에서 읽어야 하므로 그동안 잡을 띄우지 못한다.

선언이 바뀌어 잡을 다시 띄우는 도중에 S3가 내려가는 경우는 여기서 만들지 못한다(선언은 git으로만
바꾼다). 그 경우는 경보 `StreamingJobNotRunning`과 메인 레포의 런북이 맡는다.
"""

import time

import pytest

from tests.cluster.conftest import run

pytestmark = [pytest.mark.disrupt, pytest.mark.jobs]

KUBECONFIG = {"KUBECONFIG": ".local/kubeconfig"}
JOB = "bronze-behavior"
JOBMANAGER = f"app={JOB},component=jobmanager"
S3_GATEWAY = "app.kubernetes.io/name=seaweedfs,app.kubernetes.io/component=s3"
# JobManager가 뜨는 데 30~45초가 걸린다. 그보다 길게 S3를 내려 둔다.
S3_DOWN_SECONDS = 120
KILL_EVERY_SECONDS = 5
RECOVERY_SECONDS = 10 * 60
POLL_SECONDS = 5


def delete_pods(namespace: str, selector: str) -> None:
    deleted = run(
        "kubectl", "delete", "pods", "--namespace", namespace, "--selector", selector,
        "--grace-period=0", "--force", "--wait=false",
        env=KUBECONFIG,
    )  # fmt: skip
    assert deleted.returncode == 0, deleted.stderr


def job_state() -> str:
    shown = run(
        "kubectl", "get", "flinkdeployment", JOB, "--namespace", "flink",
        "--output", "jsonpath={.status.jobStatus.state}",
        env=KUBECONFIG,
    )  # fmt: skip
    return shown.stdout.strip()


def test_infra_r28_job_returns_to_running_after_starting_while_storage_was_down() -> None:
    """[INFRA-R28] S3가 내려가 있는 동안 뜬 잡이 S3가 돌아온 뒤 10분 안에 실행 중이 된다."""
    assert job_state() == "RUNNING", "잡이 실행 중인 상태에서 시작한다"

    delete_pods("storage", S3_GATEWAY)
    delete_pods("flink", JOBMANAGER)
    down_until = time.monotonic() + S3_DOWN_SECONDS
    seen = set()
    while time.monotonic() < down_until:
        # 관문이 다시 뜨는 대로 지워, JobManager가 뜨는 동안 S3에 닿지 못하게 한다.
        delete_pods("storage", S3_GATEWAY)
        seen.add(job_state())
        time.sleep(KILL_EVERY_SECONDS)
    assert seen != {"RUNNING"}, (
        "S3가 내려가 있는 동안에도 잡이 계속 실행 중이었다. 장애가 만들어지지 않았다"
    )

    deadline = time.monotonic() + RECOVERY_SECONDS
    while job_state() != "RUNNING":
        assert time.monotonic() < deadline, f"10분 안에 실행 중이 되지 않았다(지금 {job_state()})"
        time.sleep(POLL_SECONDS)
