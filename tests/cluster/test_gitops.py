"""Argo CD가 선언을 반영하고 손으로 고친 것을 되돌리는지(INFRA-R10)."""

import time

import httpx
import pytest

from tests.cluster.conftest import Connection, run

pytestmark = pytest.mark.cluster

STATES = (
    "jsonpath={range .items[*]}{.metadata.name} {.status.sync.status} "
    r"{.status.health.status}{'\n'}{end}"
)
TOPIC = ("--namespace", "kafka", "kafkatopic", "commerce.behavior.v1")
RETENTION = r"jsonpath={.spec.config.retention\.ms}"
JOBS = {"bronze-behavior", "silver-behavior", "gold-behavior", "silver-products"}


def application_states() -> dict[str, list[str]]:
    listed = run("kubectl", "--namespace", "argocd", "get", "applications", "--output", STATES)
    assert listed.returncode == 0, listed.stderr
    return {line.split()[0]: line.split()[1:] for line in listed.stdout.splitlines() if line}


def test_infra_r10_every_application_is_synced_and_healthy() -> None:
    """[INFRA-R10] 띄운 뒤 모든 Application이 Synced, Healthy다."""
    states = application_states()

    expected = {
        "root",
        "cert-manager",
        "pki",
        "strimzi",
        "cloudnative-pg",
        "flink-operator",
        "clickhouse-operator",
        "clickhouse",
        "kafka",
        "catalog-db",
        "schema-registry",
        "seaweedfs",
        "polaris",
        "catalog-setup",
        "registry",
        "harbor",
        "registry-setup",
        "monitoring",
        "monitoring-dashboards",
        "monitoring-config",
        "commerce-db",
    }
    # 잡 셋과 그 잡이 읽는 변경 수집은 빼고 띄울 수 있다. 떠 있으면 아래 검사가 같이 본다.
    assert set(states) - JOBS - {"cdc"} == expected
    assert all(state == ["Synced", "Healthy"] for state in states.values()), states


@pytest.mark.jobs
def test_infra_r16_streaming_jobs_are_applications() -> None:
    """[INFRA-R16] 잡 셋은 Application으로 선언되어 Argo CD가 반영한다."""
    states = application_states()

    assert set(states) >= JOBS
    assert all(states[job] == ["Synced", "Healthy"] for job in JOBS), states


def test_infra_r10_manual_change_is_reverted() -> None:
    """[INFRA-R10] 선언과 다르게 손으로 고친 값은 Argo CD가 되돌린다."""
    declared = run("kubectl", "get", *TOPIC, "--output", RETENTION).stdout
    assert declared == "86400000"

    patch = '{"spec":{"config":{"retention.ms":3600000}}}'
    patched = run("kubectl", "patch", *TOPIC, "--type", "merge", "--patch", patch)
    assert patched.returncode == 0, patched.stderr

    deadline = time.monotonic() + 180
    current = ""
    while time.monotonic() < deadline:
        current = run("kubectl", "get", *TOPIC, "--output", RETENTION).stdout
        if current == declared:
            break
        time.sleep(3)
    assert current == declared


def test_argocd_screen_accepts_tls_and_the_admin_password(connection: Connection) -> None:
    """Argo CD의 화면은 로컬 CA로 검증한 TLS와 관리자 비밀번호로 로그인된다."""
    credentials = {"username": "admin", "password": connection.argocd_admin_password}

    response = httpx.post(
        f"{connection.argocd_url}/api/v1/session",
        json=credentials,
        verify=connection.local_ca,
        timeout=15,
    )

    assert response.status_code == httpx.codes.OK, response.text
    assert response.json()["token"]


def test_argocd_screen_serves_nothing_to_anonymous_or_plaintext_requests(
    connection: Connection,
) -> None:
    """Argo CD는 로그인하지 않은 요청을 거부하고, 평문(HTTP) 요청은 HTTPS로 돌려보내기만 한다."""
    anonymous = httpx.get(
        f"{connection.argocd_url}/api/v1/applications", verify=connection.local_ca, timeout=15
    )
    plain = connection.argocd_url.replace("https://", "http://", 1)

    assert anonymous.status_code == httpx.codes.UNAUTHORIZED, anonymous.text
    try:
        response = httpx.get(f"{plain}/api/v1/applications", timeout=15)
    except httpx.TransportError:
        return
    # 같은 포트가 평문도 받지만 내용은 주지 않고 HTTPS 주소로 돌려보낸다.
    assert response.status_code == httpx.codes.TEMPORARY_REDIRECT, response.text
    assert response.headers["location"].startswith("https://")
