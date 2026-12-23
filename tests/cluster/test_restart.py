"""노드가 다시 시작된 뒤의 회복(INFRA-R26). 떠 있는 클러스터를 통째로 재시작하므로 손으로만 돌린다.

uv run pytest -m restart    # 잡 셋까지 전부 준비된 클러스터에서 시작한다(약 20분)

Docker나 Mac이 다시 켜지면 노드가 재시작되고 Pod가 순서 없이 한꺼번에 뜬다. CPU 상한의 합이
가용 코어를 넘으면 이때 API 서버가 느려져 컨트롤러들이 재시작을 반복한다(메인 레포 변경 010).
"""

import time

import pytest

from tests.cluster.conftest import run

KUBECONFIG = {"KUBECONFIG": ".local/kubeconfig"}
NODE = "tidelake-control-plane"
RECOVERY_SECONDS = 15 * 60
SETTLED_SECONDS = 5 * 60
POLL_SECONDS = 15
# Pod마다 한 줄: 소유자 종류, 컨테이너별 준비 여부, 컨테이너별 재시작 횟수.
PODS = (
    "jsonpath={range .items[*]}{.metadata.namespace}/{.metadata.name}"
    " {.metadata.ownerReferences[0].kind}"
    " {.status.containerStatuses[*].ready}"
    " | {.status.containerStatuses[*].restartCount}{'\\n'}{end}"
)


def pods() -> dict[str, tuple[bool, int]] | None:
    """계속 떠 있는 Pod의 준비 여부와 재시작 횟수 합. API 서버가 대답하지 않으면 None."""
    listed = run(
        "kubectl",
        "get",
        "pods",
        "--all-namespaces",
        "--request-timeout=10s",
        "--output",
        PODS,
        env=KUBECONFIG,
    )
    if listed.returncode != 0:
        return None
    found: dict[str, tuple[bool, int]] = {}
    for line in listed.stdout.splitlines():
        status, _, restarts = line.partition(" | ")
        name, owner, *ready = status.split()
        if owner == "Job":
            continue
        found[name] = (
            bool(ready) and all(r == "true" for r in ready),
            sum(map(int, restarts.split())),
        )
    return found


APPLICATIONS = (
    "jsonpath={range .items[*]}{.metadata.name}"
    " {.status.sync.status} {.status.health.status}{'\\n'}{end}"
)


def unhealthy_applications() -> list[str] | None:
    """Synced, Healthy가 아닌 Application. 잡의 Application은 잡이 실행 중이어야 Healthy다.

    Pod가 준비돼도 잡 제출이 실패한 JobManager는 잡 없이 떠 있다. Pod만 보면 이 상태를 놓친다.
    """
    listed = run(
        "kubectl",
        "get",
        "applications",
        "--namespace",
        "argocd",
        "--request-timeout=10s",
        "--output",
        APPLICATIONS,
        env=KUBECONFIG,
    )
    if listed.returncode != 0:
        return None
    rows = [line.split() for line in listed.stdout.splitlines() if line.strip()]
    return sorted(f"application/{row[0]}" for row in rows if row[1:] != ["Synced", "Healthy"])


def not_ready() -> list[str] | None:
    """준비되지 않은 Pod와 Application. API 서버가 대답하지 않으면 None."""
    current = pods()
    applications = unhealthy_applications()
    if current is None or applications is None:
        return None
    return sorted(name for name, (ok, _) in current.items() if not ok) + applications


@pytest.mark.restart
def test_infra_r26_every_pod_is_ready_again_after_the_node_restarts() -> None:
    """[INFRA-R26] 전부 떠 있는 클러스터의 노드를 재시작해도 15분 안에 모든 Pod가 준비된다.

    잡이 다시 실행 중인지까지 본다(Application 전체가 Healthy).
    """
    assert pods() is not None, "클러스터에 닿지 않는다"

    assert run("docker", "restart", NODE).returncode == 0
    deadline = time.monotonic() + RECOVERY_SECONDS
    waiting = not_ready()
    while waiting != [] and time.monotonic() < deadline:
        time.sleep(POLL_SECONDS)
        waiting = not_ready()

    assert waiting == [], f"15분 안에 준비되지 않음: {waiting}"
    before = pods()
    time.sleep(SETTLED_SECONDS)
    after = pods()
    assert before is not None
    assert after is not None
    grown = sorted(
        name for name, (_, count) in after.items() if count > before.get(name, (True, 0))[1]
    )
    assert grown == [], f"회복한 뒤에도 재시작이 이어짐: {grown}"
    assert not_ready() == []
