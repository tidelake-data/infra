"""선언만 보고 판정할 수 있는 요구사항(INFRA-R4, R8, R9, R10, R14, R19, R20, R21)을 검증한다."""

import os
import re
import subprocess
import tomllib
import xml.etree.ElementTree as ET  # 레포 안의 선언만 읽는다
from pathlib import Path
from typing import Any

import pytest
import yaml

from tests.static import manifests
from tests.static.manifests import ROOT

# 전부 띄우고 e2e를 돌려 잰 최대 사용량으로 상한을 낮춘 뒤의 합에 맞춘 한도다(메인 레포 변경 007).
# 변경 수집(원천 DB, Connect, 잡 하나)을 더하면서 1GiB를 올렸다(변경 012).
# Docker에 준 메모리는 23.43GiB이고 노드의 실제 사용량은 약 18GiB다. 아래 OOM 기록의 상한을
# 넓히려고 0.5GiB를 올렸다(사용자 결정, 2026-12-27).
MEMORY_BUDGET_BYTES = 22 * 2**30 + 512 * 2**20
# Docker VM의 CPU(8코어, `docker info`의 CPUs)의 1.5배다. 상한의 합이 32.8코어일 때는
# 노드가 다시 시작되면 Pod가 한꺼번에 뜨면서 CPU가 포화되고 API 서버가 느려져
# 컨트롤러들이 재시작을 반복했다. 10코어로 묶으면 포화는 없었지만 일이 몰리는 곳
# (잡 파일을 받는 S3)이 모자랐다(메인 레포 변경 010).
CPU_BUDGET_MILLIS = 12_000
# 메모리 부족으로 죽은 기록이 있어 상한을 넓힌 컨테이너와 그 아래로 내려가면 안 되는 상한.
# 키는 (소유 워크로드, 컨테이너 이름)이다. 모두 2026-12-27의 기록이다.
MEMORY_LIMIT_FLOORS_MI = {
    # 768Mi에서 최대 766Mi까지 써 OOMKilled로 22회 재시작했다. 컨트롤러가 죽어 있으면 새 선언이
    # 반영되지 않아 띄우기가 시간 초과로 끝난다.
    ("StatefulSet/argocd-application-controller", "application-controller"): 1024,
    # 잡 넷이 함께 뜰 때 512Mi에서 OOMKilled 1회.
    ("Deployment/seaweedfs-s3", "seaweedfs"): 640,
    # 잡 둘이 잡 파일을 함께 올릴 때 384Mi에서 OOMKilled 1회.
    ("StatefulSet/seaweedfs-volume", "seaweedfs"): 512,
}
# 스크립트가 직접 적용해도 되는 것(INFRA-R10). 그 밖의 구성 요소는 Argo CD가 반영한다.
ALLOWED_DIRECT_APPLY = {
    "helm upgrade --install argocd",
    "helm upgrade --install root",
}
DIRECT_APPLY = re.compile(
    r"\b(helm\s+(?:upgrade|install)\b[^\n|;&]*|kubectl\s+(?:apply|create|replace)\b[^\n|;&]*)"
)


def test_infra_r4_declared_topics_match_the_pinned_contract() -> None:
    """[INFRA-R4] 선언한 토픽 이름의 집합이 고정한 contracts 커밋의 토픽 정의와 같다."""
    lock = tomllib.loads((ROOT / "contracts.lock").read_text(encoding="utf-8"))
    contracts = Path(os.environ.get("CONTRACTS_DIR", ROOT.parent / "contracts"))
    shown = subprocess.run(  # noqa: S603  # 고정된 git 명령이고 커밋 값은 레포의 잠금 파일에서 온다
        ["git", "-C", str(contracts), "show", f"{lock['commit']}:topics.toml"],  # noqa: S607
        capture_output=True,
        text=True,
        check=True,
    )
    expected = set(tomllib.loads(shown.stdout)["topics"])

    declared = {
        doc["spec"].get("topicName", doc["metadata"]["name"])
        for doc in manifests.rendered()
        if doc.get("kind") == "KafkaTopic"
    }

    assert declared == expected


def kafka_topics() -> dict[str, dict[str, object]]:
    return {
        doc["spec"].get("topicName", doc["metadata"]["name"]): doc["spec"]
        for doc in manifests.rendered()
        if doc.get("kind") == "KafkaTopic"
    }


def test_infra_r18_behavior_topic_takes_its_timestamps_from_the_broker() -> None:
    """[INFRA-R18] 행동 이벤트 토픽의 기록 시각은 브로커가 받은 시각이다(LogAppendTime)."""
    config = kafka_topics()["commerce.behavior.v1"]["config"]

    assert isinstance(config, dict)
    assert config["message.timestamp.type"] == "LogAppendTime"


def test_infra_r13_quarantine_topic_is_written_by_streaming_and_read_by_e2e() -> None:
    """[INFRA-R13] 격리 토픽에 쓸 수 있는 것은 streaming뿐이고, 읽을 수 있는 것은 e2e뿐이다."""
    grants: dict[str, set[str]] = {}
    for doc in manifests.rendered():
        if doc.get("kind") != "KafkaUser":
            continue
        for acl in doc["spec"]["authorization"]["acls"]:
            if acl["resource"].get("name") == "commerce.behavior.dlq.v1":
                grants.setdefault(doc["metadata"]["name"], set()).update(acl["operations"])

    assert grants == {"streaming": {"Write", "Describe"}, "e2e": {"Read", "Describe"}}


def test_infra_r8_every_container_declares_requests_and_limits() -> None:
    """[INFRA-R8] 모든 컨테이너에 자원 요청과 상한(메모리 포함)이 있다."""
    found = manifests.containers(manifests.rendered())
    assert found, "렌더링 결과에 컨테이너가 없다"

    missing = [
        f"{c.owner}:{c.name}"
        for c in found
        if "memory" not in c.resources.get("requests", {})
        or "cpu" not in c.resources.get("requests", {})
        or "memory" not in c.resources.get("limits", {})
    ]

    assert missing == []


def test_infra_r8_memory_limits_fit_the_local_budget() -> None:
    """[INFRA-R8] 계속 떠 있는 컨테이너의 메모리 상한 합이 한도(22.5GiB) 이하다."""
    running = [c for c in manifests.containers(manifests.rendered()) if c.long_running]

    total = sum((c.memory_limit_bytes or 0) * c.replicas for c in running)

    assert total <= MEMORY_BUDGET_BYTES, f"합계 {total / 2**30:.2f}GiB"


@pytest.mark.parametrize(
    ("owner", "name"), sorted(MEMORY_LIMIT_FLOORS_MI), ids=lambda value: str(value)
)
def test_infra_r8_memory_limit_stays_above_the_oom_record(owner: str, name: str) -> None:
    """[INFRA-R8] 메모리 부족으로 죽은 기록이 있는 컨테이너의 상한이 넓힌 값 밑으로 가지 않는다."""
    found = [
        c for c in manifests.containers(manifests.rendered()) if (c.owner, c.name) == (owner, name)
    ]
    assert len(found) == 1, f"{owner}:{name} 컨테이너가 {len(found)}개다"

    limit = found[0].memory_limit_bytes

    assert limit is not None
    assert limit >= MEMORY_LIMIT_FLOORS_MI[(owner, name)] * 2**20, f"상한 {limit / 2**20:.0f}Mi"


def test_infra_r8_every_long_running_container_declares_a_cpu_limit() -> None:
    """[INFRA-R8] 계속 떠 있는 컨테이너에는 전부 CPU 상한이 있다."""
    running = [c for c in manifests.containers(manifests.rendered()) if c.long_running]

    missing = [f"{c.owner}:{c.name}" for c in running if c.cpu_limit_millis is None]

    assert missing == []


def test_infra_r8_cpu_limits_fit_the_local_budget() -> None:
    """[INFRA-R8] 계속 떠 있는 컨테이너의 CPU 상한 합이 한도(12코어) 이하다."""
    running = [c for c in manifests.containers(manifests.rendered()) if c.long_running]

    total = sum((c.cpu_limit_millis or 0) * c.replicas for c in running)

    assert total <= CPU_BUDGET_MILLIS, f"합계 {total / 1000:.2f}코어"


def test_infra_r8_cpu_request_does_not_exceed_the_limit() -> None:
    """[INFRA-R8] CPU 요청이 상한보다 큰 컨테이너는 없다(있으면 Pod가 만들어지지 않는다)."""
    over = [
        f"{c.owner}:{c.name}"
        for c in manifests.containers(manifests.rendered())
        if c.cpu_limit_millis is not None and (c.cpu_request_millis or 0) > c.cpu_limit_millis
    ]

    assert over == []


def test_infra_r9_images_are_pinned() -> None:
    """[INFRA-R9] 모든 이미지는 태그나 다이제스트로 고정하고 latest를 쓰지 않는다."""
    unpinned = []
    for container in manifests.containers(manifests.rendered()):
        image = container.image
        if image is None:
            continue
        name = image.rsplit("/", 1)[-1]
        tag = name.split(":", 1)[1] if ":" in name and "@" not in name else None
        if "@sha256:" not in image and tag in (None, "", "latest"):
            unpinned.append(f"{container.owner}:{container.name} {image}")

    assert unpinned == []


def test_infra_r9_chart_and_kafka_versions_are_pinned() -> None:
    """[INFRA-R9] 차트 소스와 Kafka 버전은 정확한 버전으로 고정한다."""
    floating = []
    for app in manifests.applications():
        sources = app["spec"].get("sources") or [app["spec"]["source"]]
        for source in sources:
            version = str(source.get("targetRevision", ""))
            if "chart" in source and not re.fullmatch(r"v?\d+\.\d+\.\d+", version):
                floating.append(f"{app['metadata']['name']}: {source['chart']} {version!r}")
    kafka = [doc for doc in manifests.rendered() if doc.get("kind") == "Kafka"]
    assert len(kafka) == 1
    assert re.fullmatch(r"\d+\.\d+\.\d+", str(kafka[0]["spec"]["kafka"]["version"]))

    assert floating == []


@pytest.mark.parametrize("script", sorted((ROOT / "scripts").glob("*.sh")), ids=lambda p: p.name)
def test_infra_r10_scripts_apply_only_the_bootstrap(script: Path) -> None:
    """[INFRA-R10] 스크립트는 Argo CD 설치, 루트 Application, 로컬 Secret만 직접 적용한다."""
    lines = script.read_text(encoding="utf-8").splitlines()
    text = "\n".join(line for line in lines if not line.lstrip().startswith("#"))
    commands = {" ".join(match.split()) for match in DIRECT_APPLY.findall(text)}

    unexpected = {
        command
        for command in commands
        if not any(command.startswith(allowed) for allowed in ALLOWED_DIRECT_APPLY)
        and not (script.name == "secrets.sh" and command.startswith("kubectl create secret"))
    }

    assert unexpected == set()


def test_infra_r10_applications_sync_and_heal_automatically() -> None:
    """[INFRA-R10] 모든 Application은 자동 동기화, 정리, 자기 복구를 켠다."""
    apps = manifests.applications()
    assert apps

    for app in apps:
        automated = app["spec"]["syncPolicy"]["automated"]
        assert automated == {"prune": True, "selfHeal": True}, app["metadata"]["name"]


def test_infra_r14_repo_holds_no_secret_values() -> None:
    """[INFRA-R14] 레포의 선언에 값이 든 Secret이 없다."""
    offenders = []
    for path in sorted(ROOT.rglob("*.yaml")):
        relative = path.relative_to(ROOT)
        if relative.parts[0] in {".venv", ".git", ".local"} or "templates" in relative.parts:
            continue
        for doc in yaml.safe_load_all(path.read_text(encoding="utf-8")):
            is_secret = isinstance(doc, dict) and doc.get("kind") == "Secret"
            if is_secret and (doc.get("data") or doc.get("stringData")):
                offenders.append(str(relative))

    assert offenders == []


def test_infra_r14_our_charts_render_no_secret_values() -> None:
    """[INFRA-R14] 직접 만든 차트와 선언이 렌더링한 결과에도 값이 든 Secret이 없다."""
    ours = []
    for app in manifests.applications():
        sources = app["spec"].get("sources") or [app["spec"]["source"]]
        if all("chart" not in source for source in sources):
            ours += manifests.render_application(app)

    offenders = [
        doc["metadata"]["name"]
        for doc in ours
        if doc.get("kind") == "Secret" and (doc.get("data") or doc.get("stringData"))
    ]

    assert offenders == []


# ClickHouse가 평문으로 여는 포트의 설정 이름. 서버의 기본 설정에 켜져 있어 선언에서 지워야 한다.
PLAINTEXT_PORT_SETTINGS = {
    "http_port",
    "tcp_port",
    "mysql_port",
    "postgresql_port",
    "interserver_http_port",
}
TLS_PORT_NAMES = {"https", "secureclient"}


def clickhouse_installation() -> dict[str, Any]:
    found = [doc for doc in manifests.rendered() if doc.get("kind") == "ClickHouseInstallation"]
    assert len(found) == 1
    return found[0]


def clickhouse_server_config() -> list[ET.Element]:
    """선언이 서버에 넣는 설정 파일(XML)의 뿌리 목록."""
    files = clickhouse_installation()["spec"]["configuration"]["files"]
    return [
        ET.fromstring(text)  # noqa: S314  # 레포 안의 선언만 읽는다
        for name, text in files.items()
        if name.endswith(".xml") and isinstance(text, str)
    ]


def test_infra_r19_clickhouse_image_is_pinned_to_an_exact_version() -> None:
    """[INFRA-R19] ClickHouse 이미지는 네 자리 버전으로 고정한다."""
    images = [
        c.image
        for c in manifests.containers(manifests.rendered())
        if c.owner.startswith("ClickHouseInstallation/")
    ]

    assert images
    assert all(
        image is not None
        and re.fullmatch(r"clickhouse/clickhouse-server:\d+\.\d+\.\d+\.\d+", image)
        for image in images
    ), images


def test_infra_r19_clickhouse_opens_no_plaintext_port() -> None:
    """[INFRA-R19] ClickHouse는 평문 포트를 열지 않는다(서버 설정, Pod, 서비스 모두)."""
    spec = clickhouse_installation()["spec"]
    clusters = spec["configuration"]["clusters"]
    removed = {
        element.tag
        for root in clickhouse_server_config()
        for element in root
        if element.get("remove") == "1"
    }
    service_ports = {
        port["name"]
        for template in spec["templates"]["serviceTemplates"]
        for port in template["spec"]["ports"]
    }

    assert clusters
    assert all(c.get("secure") == "yes" and c.get("insecure") == "no" for c in clusters)
    assert removed >= PLAINTEXT_PORT_SETTINGS
    assert service_ports <= TLS_PORT_NAMES
    # 서비스 틀을 지정하지 않으면 오퍼레이터가 평문 포트가 든 기본 서비스를 만든다.
    assert spec["defaults"]["templates"]["serviceTemplate"]


def test_infra_r19_operator_reaches_clickhouse_over_verified_tls() -> None:
    """[INFRA-R19] 오퍼레이터는 HTTPS로 붙고 서버 인증서를 로컬 CA로 검증한다."""
    configs = [
        doc
        for doc in manifests.rendered()
        if doc.get("kind") == "ConfigMap" and doc["metadata"]["name"] == "clickhouse-operator-files"
    ]
    assert len(configs) == 1
    config = yaml.safe_load(configs[0]["data"]["config.yaml"])
    access = config["clickhouse"]["access"]
    tls = config["security"]["clickhouse"]["tls"]

    assert (access["scheme"], access["port"]) == ("https", 8443)
    assert tls["verify"] == "Strict"
    assert tls["rootCASecretRef"]["name"]


def test_infra_r14_clickhouse_operator_renders_no_default_password() -> None:
    """[INFRA-R14] 오퍼레이터 차트의 기본 계정 Secret(비밀번호가 박혀 있다)을 만들지 않는다."""
    operator = next(
        app for app in manifests.applications() if app["metadata"]["name"] == "clickhouse-operator"
    )

    secrets = [doc for doc in manifests.render_application(operator) if doc.get("kind") == "Secret"]

    assert secrets == []


def clickhouse_users() -> dict[str, dict[str, Any]]:
    """계정 이름 → 그 계정의 설정(경로 → 값)."""
    users: dict[str, dict[str, Any]] = {}
    for path, value in clickhouse_installation()["spec"]["configuration"]["users"].items():
        name, _, setting = path.partition("/")
        users.setdefault(name, {})[setting] = value
    return users


def test_infra_r20_each_service_has_its_own_account_with_a_secret_password() -> None:
    """[INFRA-R20] 계정은 서비스마다 따로 있고 비밀번호는 Secret에서만 받는다."""
    users = clickhouse_users()

    assert set(users) == {"streaming", "e2e"}
    for name, settings in users.items():
        credentials = {key: value for key, value in settings.items() if key.startswith("password")}
        assert list(credentials) == ["password_sha256_hex"], name
        reference = credentials["password_sha256_hex"]["valueFrom"]["secretKeyRef"]
        assert reference["key"] == f"{name}-password-sha256", name


def test_infra_r20_accounts_are_granted_only_their_actions_on_gold() -> None:
    """[INFRA-R20] streaming은 gold에 쓰고 e2e는 gold를 읽기만 한다. 그 밖의 권한은 없다."""
    grants = {name: settings["grants/query"] for name, settings in clickhouse_users().items()}

    assert grants == {
        "streaming": ["GRANT SELECT, INSERT, CREATE TABLE ON gold.*"],
        "e2e": ["GRANT SELECT ON gold.*"],
    }


def test_infra_r20_gold_database_is_declared() -> None:
    """[INFRA-R20] 계정이 쓰는 gold 데이터베이스를 서버가 시작할 때 만든다."""
    queries = [
        query.text
        for root in clickhouse_server_config()
        for query in root.iterfind("./startup_scripts/scripts/query")
    ]

    assert queries == ["CREATE DATABASE IF NOT EXISTS gold"]


REGISTRY_ADDRESS = "localhost:8444"
REGISTRY_PORT = 8444


def application(name: str) -> dict[str, Any]:
    found = [app for app in manifests.applications() if app["metadata"]["name"] == name]
    assert len(found) == 1, f"Application {name}이 하나가 아니다"
    return found[0]


def harbor() -> list[dict[str, Any]]:
    return manifests.render_application(application("harbor"))


def named(docs: list[dict[str, Any]], kind: str, name: str) -> dict[str, Any]:
    found = [doc for doc in docs if doc.get("kind") == kind and doc["metadata"]["name"] == name]
    assert len(found) == 1, f"{kind}/{name}이 하나가 아니다"
    return found[0]


def test_infra_r21_harbor_images_are_one_pinned_release() -> None:
    """[INFRA-R21] Harbor의 모든 이미지는 같은 릴리스 태그로 고정한다."""
    tags = {str(c.image).rsplit(":", 1)[-1] for c in manifests.containers(harbor()) if c.image}

    assert len(tags) == 1, tags
    assert re.fullmatch(r"v\d+\.\d+\.\d+", next(iter(tags)))


def test_infra_r21_harbor_core_probes_tolerate_a_busy_node() -> None:
    """[INFRA-R21] core의 생존 검사는 노드가 CPU를 기다리는 동안 응답이 늦어도 재시작하지 않는다.

    차트 기본값(1초 안에 응답, 2번 실패)에서는 노드가 바쁠 때 core가 80분에 10번 재시작했다.
    """
    deployment = named(harbor(), "Deployment", "harbor-core")
    (core,) = [
        c for c in deployment["spec"]["template"]["spec"]["containers"] if c["name"] == "core"
    ]

    assert core["livenessProbe"]["timeoutSeconds"] == 5
    assert core["livenessProbe"]["failureThreshold"] == 6
    assert core["readinessProbe"]["timeoutSeconds"] == 5
    assert core["readinessProbe"]["failureThreshold"] == 3


def test_infra_r14_harbor_renders_no_secret_values() -> None:
    """[INFRA-R14] Harbor 차트에 박힌 기본 비밀값(관리자, 암호화 키 등)을 쓰지 않는다."""
    filled = [
        f"{doc['metadata']['name']}:{key}"
        for doc in harbor()
        if doc.get("kind") == "Secret"
        for key, value in {**(doc.get("data") or {}), **(doc.get("stringData") or {})}.items()
        if value
    ]

    assert filled == []


def test_infra_r21_harbor_components_talk_over_tls() -> None:
    """[INFRA-R21] 외부 주소와 구성 요소 사이의 주소가 모두 HTTPS이고 DB는 인증서를 검증한다."""
    settings = named(harbor(), "ConfigMap", "harbor-core")["data"]
    urls = {
        key: value
        for key, value in settings.items()
        if key.endswith("_URL") and "REDIS" not in key and value
    }

    assert settings["EXT_ENDPOINT"] == f"https://{REGISTRY_ADDRESS}"
    assert urls
    assert all(value.startswith("https://") for value in urls.values()), urls
    assert settings["POSTGRESQL_SSLMODE"] in {"verify-ca", "verify-full"}


def test_infra_r21_harbor_serves_nothing_over_plain_http() -> None:
    """[INFRA-R21] 접속점의 평문 포트는 HTTPS로 돌려보내기만 하고 노드 밖으로 내지 않는다."""
    docs = harbor()
    service = named(docs, "Service", "harbor")
    config = named(docs, "ConfigMap", "harbor-nginx")["data"]["nginx.conf"]
    plain = [block for block in config.split("server {")[1:] if "listen 8080;" in block]

    assert service["spec"].get("type", "ClusterIP") == "ClusterIP"
    assert plain
    assert all("proxy_pass" not in block and "return 301 https://" in block for block in plain)


def test_infra_r21_registry_database_accepts_tls_only() -> None:
    """[INFRA-R21] 저장소의 DB는 TLS 접속만 받는다."""
    cluster = named(manifests.render_application(application("registry")), "Cluster", "registry-db")

    assert cluster["spec"]["postgresql"]["pg_hba"] == [
        "hostssl all all all scram-sha-256",
        "hostnossl all all all reject",
    ]


def test_infra_r21_host_and_nodes_reach_the_registry_at_one_address() -> None:
    """[INFRA-R21] 호스트와 노드가 같은 주소로 저장소에 붙고, 노드는 로컬 CA로 인증서를 검증한다."""
    kind = yaml.safe_load((ROOT / "kind/cluster.yaml").read_text(encoding="utf-8"))
    mappings = [m for node in kind["nodes"] for m in node["extraPortMappings"]]
    docs = manifests.render_application(application("registry"))
    hosts = named(docs, "ConfigMap", "registry-node")["data"]["hosts.toml"]
    trust = tomllib.loads(hosts)
    pod = named(docs, "DaemonSet", "registry-node")["spec"]["template"]["spec"]

    assert {
        "containerPort": REGISTRY_PORT,
        "hostPort": REGISTRY_PORT,
        "listenAddress": "127.0.0.1",
    } in mappings
    assert trust["server"] == f"https://{REGISTRY_ADDRESS}"
    assert list(trust["host"]) == [f"https://{REGISTRY_ADDRESS}"]
    assert trust["host"][f"https://{REGISTRY_ADDRESS}"]["ca"]
    assert "skip_verify" not in hosts
    assert pod["hostNetwork"] is True
    assert any(
        volume.get("hostPath", {}).get("path") == "/etc/containerd/certs.d"
        for volume in pod["volumes"]
    )


ARGOCD_HOST_PORT = 8445
ARGOCD_NODE_PORT = 32445


def test_argocd_screen_is_reachable_from_the_host_over_tls_only() -> None:
    """Argo CD의 화면은 호스트의 8445에서 HTTPS로만 닿고, 인증서는 로컬 CA가 발급한다."""
    kind = yaml.safe_load((ROOT / "kind/cluster.yaml").read_text(encoding="utf-8"))
    mappings = [m for node in kind["nodes"] for m in node["extraPortMappings"]]
    argocd = manifests.render_argocd()
    ports = {
        port["name"]: port.get("nodePort")
        for port in named(argocd, "Service", "argocd-server")["spec"]["ports"]
    }
    params = named(argocd, "ConfigMap", "argocd-cmd-params-cm")["data"]
    pki = manifests.render_application(application("pki"))
    certificate = named(pki, "Certificate", "argocd-server-tls")

    assert {
        "containerPort": ARGOCD_NODE_PORT,
        "hostPort": ARGOCD_HOST_PORT,
        "listenAddress": "127.0.0.1",
    } in mappings
    assert ports["https"] == ARGOCD_NODE_PORT
    # 평문 포트는 HTTPS로 돌려보내기만 한다. 호스트에는 잇지 않는다.
    assert params.get("server.insecure", "false") == "false"
    assert not any(m["containerPort"] == ports["http"] for m in mappings)
    assert certificate["metadata"]["namespace"] == "argocd"
    # Argo CD 서버가 이 이름의 Secret에서 인증서를 읽는다.
    assert certificate["spec"]["secretName"] == "argocd-server-tls"
    labels = certificate["spec"]["secretTemplate"]["labels"]
    assert labels["app.kubernetes.io/part-of"] == "argocd"
    assert "localhost" in certificate["spec"]["dnsNames"]
    assert certificate["spec"]["issuerRef"]["name"] == "local-ca"


STREAMING_JOBS = {"bronze-behavior", "silver-behavior", "gold-behavior", "cdc-tables"}
STREAMING_IMAGE = f"{REGISTRY_ADDRESS}/tidelake/streaming"


def test_infra_r7_object_storage_has_room_for_a_full_e2e_run() -> None:
    """[INFRA-R7] 오브젝트 스토리지의 볼륨 자리가 e2e 한 번의 쓰기를 받을 만큼 있다.

    자리 20개(2GB)로는 10만 건을 보내는 동안 체크포인트와 테이블 파일로 다 차서
    쓰기가 500으로 실패했다. 지운 객체의 자리는 정리 주기가 지나야 돌아온다.
    """
    values = yaml.safe_load((ROOT / "environments/local/seaweedfs.values.yaml").read_text())
    slots = sum(directory["maxVolumes"] for directory in values["volume"]["dataDirs"])
    capacity_mb = slots * values["master"]["volumeSizeLimitMB"]

    assert capacity_mb >= 10_000


def test_infra_r17_catalog_writes_table_metadata_with_its_own_storage_key() -> None:
    """[INFRA-R17] 카탈로그는 테이블을 만들 때 메타데이터를 자기 키로 저장소에 쓴다.

    STS가 없으면 Polaris의 파일 입출력은 AWS SDK의 기본 순서로 키를 찾는다. 그 순서가 읽는
    환경변수가 없으면 테이블 만들기가 서버 오류로 끝난다.
    """
    docs = manifests.render_application(application("polaris"))
    container = named(docs, "Deployment", "polaris")["spec"]["template"]["spec"]["containers"][0]
    env = {item["name"]: item for item in container["env"]}

    for name, key in {
        "AWS_ACCESS_KEY_ID": "access-key",
        "AWS_SECRET_ACCESS_KEY": "secret-key",
    }.items():
        assert name in env, f"{name}이 없다"
        assert env[name]["valueFrom"]["secretKeyRef"] == {
            "name": "s3-credentials-polaris",
            "key": key,
        }


def flink_deployments() -> dict[str, dict[str, Any]]:
    return {
        doc["metadata"]["name"]: doc
        for doc in manifests.rendered()
        if doc.get("kind") == "FlinkDeployment"
    }


def job_env(deployment: dict[str, Any]) -> dict[str, dict[str, Any]]:
    pod = deployment["spec"]["podTemplate"]["spec"]
    return {entry["name"]: entry for c in pod["containers"] for entry in c.get("env", [])}


def test_infra_r16_all_three_streaming_jobs_are_declared() -> None:
    """[INFRA-R16] 스트리밍 잡 셋(bronze, silver, gold)을 선언으로 배포한다."""
    assert set(flink_deployments()) == STREAMING_JOBS


def test_infra_r16_streaming_job_image_is_a_pinned_commit_in_the_cluster_registry() -> None:
    """[INFRA-R16] 잡 이미지는 클러스터의 저장소에서 받고 태그는 streaming의 40자 커밋 해시다."""
    pinned = yaml.safe_load((ROOT / "environments/local/images.yaml").read_text(encoding="utf-8"))
    deployments = flink_deployments()
    assert deployments
    for name, deployment in deployments.items():
        repository, _, tag = deployment["spec"]["image"].rpartition(":")
        pod = deployment["spec"]["podTemplate"]["spec"]
        assert repository == STREAMING_IMAGE, name
        assert re.fullmatch(r"[0-9a-f]{40}", tag), deployment["spec"]["image"]
        assert tag == pinned["images"]["streaming"], name
        # 비공개 프로젝트라 받는 계정이 있어야 한다(INFRA-R22).
        assert pod["imagePullSecrets"] == [{"name": "registry-pull"}], name


def test_infra_r16_streaming_job_survives_restarts_without_losing_position() -> None:
    """[INFRA-R16] 잡은 상태를 오브젝트 스토리지에 두고 마지막 상태에서 이어 간다."""
    deployments = flink_deployments()
    assert deployments
    for name, deployment in deployments.items():
        config = deployment["spec"]["flinkConfiguration"]
        assert config["execution.checkpointing.dir"] == f"s3://flink-state/{name}/checkpoints"
        assert config["high-availability.storageDir"] == f"s3://flink-state/{name}/ha"
        assert deployment["spec"]["job"]["upgradeMode"] == "last-state"


def test_infra_r23_a_job_that_failed_is_started_again() -> None:
    """[INFRA-R23] 실패로 끝난 잡은 오퍼레이터가 다시 띄운다.

    새 클러스터에서는 잡이 의존하는 구성 요소가 늦게 준비되어 첫 시도가 실패할 수 있다.
    실패 상태에 머물면 선언을 바꾸기 전에는 다시 뜨지 않는다.
    """
    deployments = flink_deployments()
    assert deployments
    for deployment in deployments.values():
        config = deployment["spec"]["flinkConfiguration"]
        assert config.get("kubernetes.operator.job.restart.failed") == "true"


def test_infra_r23_up_registers_schemas_before_it_waits_for_the_jobs() -> None:
    """[INFRA-R23] `up.sh`는 잡을 기다리기 전에 스키마를 등록한다.

    bronze 잡은 격리 토픽의 스키마가 등록되어 있어야 뜬다. 전부 준비된 뒤에 등록하면
    새 클러스터에서는 잡이 뜨지 못해 그 시점이 오지 않는다.
    """
    steps = [
        line.strip()
        for line in (ROOT / "scripts" / "up.sh").read_text().splitlines()
        if not line.startswith((" ", "#"))
    ]
    register = next(i for i, step in enumerate(steps) if "register-schemas.sh" in step)
    wait_all = next(i for i, step in enumerate(steps) if step.endswith(" all_ready"))

    assert register < wait_all


def test_infra_r16_each_job_gets_the_settings_its_stage_reads() -> None:
    """[INFRA-R16] 잡마다 자기 단계가 읽는 접속 정보를 받는다(격리 토픽, ClickHouse)."""
    env = {name: job_env(deployment) for name, deployment in flink_deployments().items()}

    assert set(env) == STREAMING_JOBS
    for name in ("bronze-behavior", "silver-behavior"):
        assert env[name]["KAFKA_DLQ_TOPIC"]["value"] == "commerce.behavior.dlq.v1", name
    clickhouse = env["gold-behavior"]["CLICKHOUSE_URL"]["value"]
    assert clickhouse == "https://clickhouse.clickhouse.svc:8443"
    assert "CLICKHOUSE_URL" not in env["bronze-behavior"]
    assert "KAFKA_PASSWORD" not in env["gold-behavior"]


def test_infra_r14_streaming_jobs_read_every_credential_from_secrets() -> None:
    """[INFRA-R14] 잡의 비밀번호와 키는 모두 Secret 참조이고 값이 선언에 없다."""
    sensitive = re.compile(r"PASSWORD|SECRET|ACCESS_KEY|CLIENT_ID")
    deployments = flink_deployments()
    assert deployments
    for name, deployment in deployments.items():
        guarded = [e for key, e in job_env(deployment).items() if sensitive.search(key)]
        assert guarded, name
        for entry in guarded:
            assert "value" not in entry, entry["name"]
            assert "secretKeyRef" in entry["valueFrom"], entry["name"]


# CPU 상한을 낮춘 뒤 Java 프로그램의 기동이 길어졌다(Polaris는 0.35코어에서 59초). 생존 확인이
# 그보다 먼저 실패로 판정하면 다 뜨자마자 종료되기를 반복한다(메인 레포 변경 010의 재시작 시험).
SLOW_START_SECONDS = 120


def liveness_window(probe: dict[str, Any]) -> int:
    """컨테이너가 시작한 뒤 생존 확인이 실패로 판정해 종료시키기까지의 시간(초)."""
    period = int(probe.get("periodSeconds", 10))
    return int(probe.get("initialDelaySeconds", 0)) + int(probe.get("failureThreshold", 3)) * period


@pytest.mark.parametrize("name", ["polaris", "strimzi-cluster-operator"])
def test_infra_r26_slow_starting_services_are_not_killed_before_they_are_up(name: str) -> None:
    """[INFRA-R26] 기동이 느린 서비스의 생존 확인은 120초 안에 종료시키지 않는다."""
    deployment = named(list(manifests.rendered()), "Deployment", name)
    (container,) = deployment["spec"]["template"]["spec"]["containers"]

    assert liveness_window(container["livenessProbe"]) >= SLOW_START_SECONDS


@pytest.mark.parametrize("operator", ["topicOperator", "userOperator"])
def test_infra_r26_kafka_entity_operators_are_given_time_to_start(operator: str) -> None:
    """[INFRA-R26] Kafka의 토픽·사용자 오퍼레이터는 생존 확인을 60초 뒤에 시작한다."""
    (kafka,) = [doc for doc in manifests.rendered() if doc.get("kind") == "Kafka"]

    probe = kafka["spec"]["entityOperator"][operator]["livenessProbe"]

    assert probe["initialDelaySeconds"] >= 60


def test_infra_r26_change_collector_is_given_five_minutes_to_start() -> None:
    """[INFRA-R26] 변경 수집기(Kafka Connect)의 생존 확인은 300초 뒤에 시작하고 10초를 기다린다.

    노드 재시작 뒤 CPU 상한 0.4코어 안에서 약 90초 안에 REST 포트를 열지 못해 기본 probe에
    18번 종료되었다(2026-12-27).
    """
    (connect,) = [doc for doc in manifests.rendered() if doc.get("kind") == "KafkaConnect"]

    probe = connect["spec"].get("livenessProbe", {})

    assert probe.get("initialDelaySeconds", 0) >= 300
    assert probe.get("timeoutSeconds", 0) >= 10


@pytest.mark.parametrize("name", ["seaweedfs-master", "seaweedfs-volume", "seaweedfs-filer"])
def test_infra_r27_object_storage_keeps_its_data_when_the_pod_is_recreated(name: str) -> None:
    """[INFRA-R27] 오브젝트 스토리지의 데이터 경로는 Pod와 함께 지워지지 않는 볼륨에 있다.

    카탈로그의 기록은 PostgreSQL의 영구 볼륨에 남는다. 데이터가 emptyDir에 있으면 SeaweedFS의
    선언을 고쳐 Pod가 다시 만들어질 때 파일만 사라져 테이블이 깨진다(2026-12-23).
    """
    spec = named(list(manifests.rendered()), "StatefulSet", name)["spec"]
    claimed = {claim["metadata"]["name"] for claim in spec.get("volumeClaimTemplates") or []}
    (container,) = spec["template"]["spec"]["containers"]

    data = [m["name"] for m in container["volumeMounts"] if m["mountPath"].startswith("/data")]

    assert data, "데이터 경로를 찾지 못했다"
    assert set(data) <= claimed, f"Pod와 수명이 같은 볼륨에 있는 데이터 경로: {set(data) - claimed}"
