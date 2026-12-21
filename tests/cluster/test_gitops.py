"""Argo CD가 선언을 반영하고 손으로 고친 것을 되돌리는지(INFRA-R10)."""

import time

import pytest

from tests.cluster.conftest import run

pytestmark = pytest.mark.cluster

STATES = (
    "jsonpath={range .items[*]}{.metadata.name} {.status.sync.status} "
    r"{.status.health.status}{'\n'}{end}"
)
TOPIC = ("--namespace", "kafka", "kafkatopic", "commerce.behavior.v1")
RETENTION = r"jsonpath={.spec.config.retention\.ms}"


def test_infra_r10_every_application_is_synced_and_healthy() -> None:
    """[INFRA-R10] 띄운 뒤 모든 Application이 Synced, Healthy다."""
    listed = run("kubectl", "--namespace", "argocd", "get", "applications", "--output", STATES)
    assert listed.returncode == 0, listed.stderr
    states = {line.split()[0]: line.split()[1:] for line in listed.stdout.splitlines() if line}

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
    }
    assert set(states) == expected
    assert all(state == ["Synced", "Healthy"] for state in states.values()), states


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
