"""선언을 읽는 도구(manifests.py)의 동작 검증. 차트를 내려받지 않는다."""

import pytest

from tests.static import manifests


@pytest.mark.parametrize(
    ("text", "expected"),
    [("512Mi", 512 * 2**20), ("2Gi", 2 * 2**30), ("1.5Gi", int(1.5 * 2**30)), ("1000", 1000)],
)
def test_parse_memory(text: str, expected: int) -> None:
    assert manifests.parse_memory(text) == expected


def deployment(replicas: int, resources: dict[str, object]) -> manifests.Doc:
    container = {"name": "app", "image": "example/app:1.0.0", "resources": resources}
    init = {"name": "init", "image": "example/init:1.0.0"}
    pod = {"initContainers": [init], "containers": [container]}
    return {
        "kind": "Deployment",
        "metadata": {"name": "web"},
        "spec": {"replicas": replicas, "template": {"spec": pod}},
    }


def test_containers_reads_pod_templates_with_replicas() -> None:
    found = manifests.containers([deployment(3, {"limits": {"memory": "256Mi"}})])

    by_name = {c.name: c for c in found}
    assert by_name["app"].replicas == 3
    assert by_name["app"].long_running
    assert by_name["app"].memory_limit_bytes == 256 * 2**20
    assert not by_name["init"].long_running
    assert by_name["init"].resources == {}


def test_containers_reads_jobs_and_cronjobs_as_short_lived() -> None:
    pod = {"containers": [{"name": "run", "image": "example/job:1.0.0"}]}
    job = {"kind": "Job", "metadata": {"name": "once"}, "spec": {"template": {"spec": pod}}}
    cron = {
        "kind": "CronJob",
        "metadata": {"name": "nightly"},
        "spec": {"jobTemplate": {"spec": {"template": {"spec": pod}}}},
    }

    found = manifests.containers([job, cron])

    assert [c.owner for c in found] == ["Job/once", "Job/nightly"]
    assert not any(c.long_running for c in found)


def test_containers_reads_strimzi_resources() -> None:
    pool = {
        "kind": "KafkaNodePool",
        "metadata": {"name": "combined"},
        "spec": {"replicas": 2, "resources": {"limits": {"memory": "2Gi"}}},
    }
    kafka = {
        "kind": "Kafka",
        "metadata": {"name": "tidelake"},
        "spec": {
            "entityOperator": {
                "topicOperator": {"resources": {"limits": {"memory": "256Mi"}}},
                "userOperator": {},
            },
            "kafkaExporter": {"resources": {"limits": {"memory": "128Mi"}}},
        },
    }

    found = manifests.containers([pool, kafka])

    by_name = {c.name: c for c in found}
    assert by_name["kafkaExporter"].memory_limit_bytes == 128 * 2**20
    assert by_name["kafka"].replicas == 2
    assert by_name["kafka"].image is None
    assert by_name["topicOperator"].memory_limit_bytes == 256 * 2**20
    assert by_name["userOperator"].resources == {}
    assert all(c.long_running for c in found)


def test_containers_reads_clickhouse_installations() -> None:
    container = {
        "name": "clickhouse",
        "image": "clickhouse/clickhouse-server:1.2.3.4",
        "resources": {"limits": {"memory": "2Gi"}},
    }
    installation = {
        "apiVersion": "clickhouse.altinity.com/v1",
        "kind": "ClickHouseInstallation",
        "metadata": {"name": "ch"},
        "spec": {
            "configuration": {
                "clusters": [{"name": "main", "layout": {"shardsCount": 1, "replicasCount": 2}}]
            },
            "templates": {
                "podTemplates": [{"name": "server", "spec": {"containers": [container]}}]
            },
        },
    }

    found = manifests.containers([installation])

    assert [(c.owner, c.name, c.image, c.replicas, c.long_running) for c in found] == [
        ("ClickHouseInstallation/ch", "clickhouse", "clickhouse/clickhouse-server:1.2.3.4", 2, True)
    ]
    assert found[0].memory_limit_bytes == 2 * 2**30


def test_containers_reads_cloudnative_pg_clusters() -> None:
    cluster = {
        "apiVersion": "postgresql.cnpg.io/v1",
        "kind": "Cluster",
        "metadata": {"name": "db"},
        "spec": {
            "instances": 2,
            "imageName": "example/postgres:18.0",
            "resources": {"limits": {"memory": "512Mi"}},
        },
    }

    found = manifests.containers([cluster])

    assert [(c.owner, c.image, c.replicas, c.long_running) for c in found] == [
        ("Cluster/db", "example/postgres:18.0", 2, True)
    ]
    assert found[0].memory_limit_bytes == 512 * 2**20


def test_containers_reads_flink_deployments() -> None:
    init = {
        "name": "truststore",
        "image": "example/job:abc",
        "resources": {"limits": {"memory": "64Mi"}},
    }
    deployment = {
        "kind": "FlinkDeployment",
        "metadata": {"name": "job"},
        "spec": {
            "image": "example/job:abc",
            "podTemplate": {"spec": {"initContainers": [init]}},
            "jobManager": {"resources": {"limits": {"memory": "1Gi"}}},
            "taskManager": {"replicas": 2, "resources": {"limits": {"memory": "2Gi"}}},
        },
    }

    found = manifests.containers([deployment])

    by_name = {c.name: c for c in found}
    assert by_name["jobManager"].image == "example/job:abc"
    assert by_name["jobManager"].replicas == 1
    assert by_name["taskManager"].replicas == 2
    assert by_name["taskManager"].memory_limit_bytes == 2 * 2**30
    assert by_name["jobManager"].long_running
    assert by_name["taskManager"].long_running
    assert not by_name["truststore"].long_running
    assert by_name["truststore"].resources == {"limits": {"memory": "64Mi"}}


def test_containers_reads_prometheus_with_its_config_reloader() -> None:
    operator = {
        "kind": "Deployment",
        "metadata": {"name": "operator"},
        "spec": {
            "template": {
                "spec": {
                    "containers": [
                        {
                            "name": "operator",
                            "args": [
                                "--config-reloader-cpu-limit=50m",
                                "--config-reloader-memory-limit=64Mi",
                            ],
                        }
                    ]
                }
            }
        },
    }
    prometheus = {
        "kind": "Prometheus",
        "metadata": {"name": "main"},
        "spec": {"image": "prom:v1", "resources": {"limits": {"cpu": "400m", "memory": "1Gi"}}},
    }

    found = manifests.containers([operator, prometheus])

    by_name = {c.name: c for c in found if c.owner == "Prometheus/main"}
    assert by_name["prometheus"].memory_limit_bytes == 2**30
    assert by_name["config-reloader"].cpu_limit_millis == 50
    assert by_name["config-reloader"].memory_limit_bytes == 64 * 2**20
    assert all(c.long_running for c in by_name.values())
