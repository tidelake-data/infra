"""스트리밍 잡이 의존하는 접속점이 준비된 뒤에 Flink를 시작하는지의 검증(INFRA-R28).

노드를 껐다 켜면 잡의 JobManager가 카탈로그보다 먼저 떠서 잡의 main이 연결 거부로 실패하고,
실패로 끝난 잡은 고가용성 상태가 지워져 다시 이어 가지 못한다. 그래서 잡은 의존하는 접속점이
연결을 받을 때까지 init 컨테이너에서 기다린다. 기다릴 접속점은 잡의 환경변수에서 뽑아 맞춘다.
"""

from urllib.parse import urlsplit

from tests.static import manifests

JOBS = {"bronze-behavior", "silver-behavior", "gold-behavior", "cdc-tables"}
WAIT = "wait-dependencies"
# Kafka를 읽는 잡이 접속하는 네 접속점의 환경변수.
KAFKA_JOB_ENV = ("CATALOG_URI", "S3_ENDPOINT", "KAFKA_BOOTSTRAP_SERVERS", "SCHEMA_REGISTRY_URL")
# 잡이 접속하는 주소를 담는 환경변수. URL이거나 쉼표로 나눈 host:port 목록이다.
ENDPOINT_ENV = (*KAFKA_JOB_ENV, "CLICKHOUSE_URL")


def flink_deployments() -> dict[str, manifests.Doc]:
    found = {
        doc["metadata"]["name"]: doc
        for doc in manifests.rendered()
        if doc.get("kind") == "FlinkDeployment"
    }
    assert set(found) == JOBS
    return found


def pod_spec(doc: manifests.Doc) -> manifests.Doc:
    spec: manifests.Doc = doc["spec"]["podTemplate"]["spec"]
    return spec


def wait_container(doc: manifests.Doc) -> manifests.Doc | None:
    for init in pod_spec(doc).get("initContainers", []):
        if init["name"] == WAIT:
            found: manifests.Doc = init
            return found
    return None


def main_env(doc: manifests.Doc) -> dict[str, str]:
    for container in pod_spec(doc)["containers"]:
        if container["name"] == "flink-main-container":
            return {e["name"]: str(e["value"]) for e in container.get("env", []) if "value" in e}
    raise AssertionError("flink-main-container가 없다")


def host_ports(value: str) -> set[str]:
    """URL 하나 또는 쉼표로 나눈 host:port 목록에서 host:port를 뽑는다."""
    found = set()
    for item in value.split(","):
        parts = urlsplit(item if "://" in item else f"tcp://{item}")
        assert parts.hostname and parts.port, f"호스트와 포트가 없다: {item}"
        found.add(f"{parts.hostname}:{parts.port}")
    return found


def endpoints_used(doc: manifests.Doc) -> set[str]:
    """잡이 환경변수와 체크포인트 설정으로 접속하는 host:port 목록."""
    env = main_env(doc)
    used = {hp for name in ENDPOINT_ENV if name in env for hp in host_ports(env[name])}
    return used | host_ports(str(doc["spec"]["flinkConfiguration"]["s3.endpoint"]))


def endpoints_waited(doc: manifests.Doc) -> set[str]:
    """init 컨테이너의 인자(`이름=host:port`)에서 기다리는 host:port 목록."""
    init = wait_container(doc)
    if init is None:
        return set()
    return {str(arg).partition("=")[2] for arg in init.get("args", [])}


def test_infra_r28_every_streaming_job_waits_in_an_init_container() -> None:
    """[INFRA-R28] 잡 넷 모두 wait-dependencies init 컨테이너가 있다(잡 이미지, 자원 요청·상한)."""
    problems = []
    for name, doc in flink_deployments().items():
        init = wait_container(doc)
        if init is None:
            problems.append(f"{name}: {WAIT} 없음")
            continue
        resources = init.get("resources") or {}
        for group in ("requests", "limits"):
            for resource in ("cpu", "memory"):
                if resource not in resources.get(group, {}):
                    problems.append(f"{name}: {group}.{resource} 없음")
        if init.get("image") != doc["spec"]["image"]:
            problems.append(f"{name}: 잡 이미지와 다른 이미지")
    assert not problems, problems


def test_infra_r28_jobs_wait_for_every_endpoint_they_connect_to() -> None:
    """[INFRA-R28] 잡은 환경변수와 체크포인트 설정으로 접속하는 접속점을 모두 기다린다."""
    gaps = {
        name: sorted(endpoints_used(doc) - endpoints_waited(doc))
        for name, doc in flink_deployments().items()
    }
    assert not {name: gap for name, gap in gaps.items() if gap}, gaps


def test_infra_r28_jobs_wait_only_for_endpoints_they_connect_to() -> None:
    """[INFRA-R28] 잡이 쓰지 않는 접속점은 기다리지 않는다(멈춰 있어도 잡은 떠야 한다)."""
    extra = {
        name: sorted(endpoints_waited(doc) - endpoints_used(doc))
        for name, doc in flink_deployments().items()
    }
    assert not {name: unused for name, unused in extra.items() if unused}, extra


def test_infra_r28_kafka_jobs_wait_for_catalog_storage_kafka_and_registry() -> None:
    """[INFRA-R28] Kafka를 읽는 잡은 카탈로그, S3, Kafka, 스키마 레지스트리를 기다린다."""
    kafka_jobs = {
        name: doc
        for name, doc in flink_deployments().items()
        if "KAFKA_BOOTSTRAP_SERVERS" in main_env(doc)
    }
    assert set(kafka_jobs) == {"bronze-behavior", "silver-behavior", "cdc-tables"}
    for name, doc in kafka_jobs.items():
        env, waited = main_env(doc), endpoints_waited(doc)
        for variable in KAFKA_JOB_ENV:
            assert host_ports(env[variable]) <= waited, f"{name}: {variable}를 기다리지 않는다"
