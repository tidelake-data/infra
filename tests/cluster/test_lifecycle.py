"""띄우고 지우는 명령의 동작(INFRA-R1, R2, R3, R23). 클러스터를 직접 만들고 지우므로 따로 돌린다.

uv run pytest -m lifecycle    # 없는 상태에서 시작해 띄운 채로 끝난다
uv run pytest -m teardown     # 지운다
"""

import pytest

from tests.cluster.conftest import run

KUBECONFIG = {"KUBECONFIG": ".local/kubeconfig"}


OWNED_PODS = (
    "jsonpath={range .items[*]}{.metadata.uid} {.metadata.ownerReferences[0].kind}{'\\n'}{end}"
)


def pod_uids() -> set[str]:
    """계속 떠 있는 워크로드의 Pod. 한 번 돌고 끝나는 Job의 Pod는 뺀다."""
    listed = run(
        "kubectl", "get", "pods", "--all-namespaces", "--output", OWNED_PODS, env=KUBECONFIG
    )
    assert listed.returncode == 0, listed.stderr
    pairs = [line.split() for line in listed.stdout.splitlines() if line.strip()]
    return {pair[0] for pair in pairs if pair[1:] != ["Job"]}


@pytest.mark.lifecycle
def test_infra_r2_up_fails_when_components_are_not_ready_in_time() -> None:
    """[INFRA-R2] 제한 시간 안에 준비되지 않으면 실패로 끝나고 준비되지 않은 것을 출력한다."""
    assert run("./scripts/down.sh").returncode == 0

    result = run("./scripts/up.sh", env={"UP_TIMEOUT": "20"})

    assert result.returncode != 0
    assert "준비되지 않음" in result.stderr
    assert "== Application" in result.stdout


@pytest.mark.lifecycle
def test_infra_r1_r3_up_succeeds_and_rerun_changes_nothing() -> None:
    """[INFRA-R1] [INFRA-R3] 명령 하나로 전부 뜨고, 다시 실행해도 Pod가 다시 만들어지지 않는다."""
    first = run("./scripts/up.sh")
    assert first.returncode == 0, first.stderr[-3000:] + first.stdout[-6000:]
    before = pod_uids()

    second = run("./scripts/up.sh")

    assert second.returncode == 0, second.stderr[-3000:] + second.stdout[-6000:]
    assert before
    assert pod_uids() == before


@pytest.mark.lifecycle
@pytest.mark.jobs
def test_infra_r23_fresh_cluster_ends_with_the_streaming_jobs_running() -> None:
    """[INFRA-R23] 저장소가 비어 있던 새 클러스터에서 `up.sh`가 끝나면 잡 셋이 실행 중이다."""
    states = run(
        "kubectl",
        "get",
        "flinkdeployments",
        "--namespace",
        "flink",
        "--output",
        "jsonpath={range .items[*]}{.metadata.name}={.status.jobStatus.state}{'\\n'}{end}",
        env=KUBECONFIG,
    )

    assert states.returncode == 0, states.stderr
    assert sorted(states.stdout.split()) == [
        "bronze-behavior=RUNNING",
        "gold-behavior=RUNNING",
        "silver-behavior=RUNNING",
        "silver-products=RUNNING",
    ]


@pytest.mark.teardown
def test_infra_r1_down_removes_the_cluster_and_local_files() -> None:
    """[INFRA-R1] 명령 하나로 클러스터와 접속 정보가 모두 없어진다."""
    result = run("./scripts/down.sh")

    assert result.returncode == 0, result.stderr
    assert "tidelake" not in run("kind", "get", "clusters").stdout.split()
    containers = run("docker", "ps", "--all", "--filter", "name=tidelake", "--quiet")
    assert containers.stdout.strip() == ""
    assert run("test", "!", "-e", ".local").returncode == 0
