"""Argo CD가 반영할 선언을 로컬에서 그대로 렌더링해 읽는 도구.

정적 테스트는 이 모듈이 돌려주는 문서 목록만 본다. Argo CD의 Application 정의를 출발점으로 삼으므로,
테스트가 보는 것과 클러스터에 반영되는 것이 같은 선언에서 나온다.
"""

import fnmatch
import functools
import subprocess
import tempfile
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]
ROOT_CHART = ROOT / "argocd" / "local"
TEST_REVISION = "0000000000000000000000000000000000000000"

Doc = dict[str, Any]

# 계속 떠 있는 워크로드. 메모리 예산은 이것들의 상한 합으로 잰다.
LONG_RUNNING = {
    "Deployment",
    "StatefulSet",
    "DaemonSet",
    "KafkaNodePool",
    "Kafka",
    "Cluster",
    "ClickHouseInstallation",
    "FlinkDeployment",
    "Prometheus",
}
POD_TEMPLATE_KINDS = {"Deployment", "StatefulSet", "DaemonSet", "Job"}
MEMORY_UNITS = {
    "Ki": 2**10,
    "Mi": 2**20,
    "Gi": 2**30,
    "K": 10**3,
    "M": 10**6,
    "G": 10**9,
}


@dataclass(frozen=True, slots=True)
class Container:
    """컨테이너 하나의 선언. Strimzi처럼 오퍼레이터가 Pod를 만드는 리소스도 같은 모양으로 담는다."""

    owner: str  # "<kind>/<name>"
    name: str
    image: str | None  # 오퍼레이터가 정하는 이미지는 None
    resources: Doc
    replicas: int
    long_running: bool

    @property
    def memory_limit_bytes(self) -> int | None:
        value = self.resources.get("limits", {}).get("memory")
        return None if value is None else parse_memory(str(value))

    @property
    def cpu_limit_millis(self) -> int | None:
        value = self.resources.get("limits", {}).get("cpu")
        return None if value is None else parse_cpu(str(value))

    @property
    def cpu_request_millis(self) -> int | None:
        value = self.resources.get("requests", {}).get("cpu")
        return None if value is None else parse_cpu(str(value))


def parse_memory(value: str) -> int:
    for unit, factor in MEMORY_UNITS.items():
        if value.endswith(unit):
            return int(float(value[: -len(unit)]) * factor)
    return int(value)


def parse_cpu(value: str) -> int:
    """CPU 값(`500m`, `2`, `0.5`)을 밀리코어로 바꾼다."""
    if value.endswith("m"):
        return int(value[:-1])
    return round(float(value) * 1000)


def _helm(*args: str) -> str:
    result = subprocess.run(  # noqa: S603  # 고정된 helm 하위 명령과 레포 안의 경로·버전만 넘긴다
        ["helm", "template", *args],  # noqa: S607
        capture_output=True,
        text=True,
        check=False,
        cwd=ROOT,
    )
    if result.returncode != 0:
        raise RuntimeError(f"helm template {' '.join(args)} 실패:\n{result.stderr}")
    return result.stdout


def _load(text: str) -> list[Doc]:
    return [doc for doc in yaml.safe_load_all(text) if isinstance(doc, dict)]


def template(chart: Path, *settings: str, revision: str | None = TEST_REVISION) -> list[Doc]:
    """이 레포의 차트 하나를 값(`이름=값`)으로 렌더링한다. `revision=None`은 기본값을 본다."""
    pinned = () if revision is None else (f"revision={revision}",)
    values = (*pinned, *settings)
    given = [arg for value in values for arg in ("--set", value)]
    return _load(_helm("root", str(chart), *given))


@functools.cache
def applications() -> tuple[Doc, ...]:
    """루트 Application이 만들어 내는 구성 요소별 Application 목록."""
    return tuple(doc for doc in template(ROOT_CHART) if doc.get("kind") == "Application")


def _value_args(source: Doc, workdir: Path) -> list[str]:
    helm = source.get("helm", {})
    args: list[str] = []
    for value_file in helm.get("valueFiles", []):
        # `$values/...`는 이 레포를 가리키는 참조다(Application의 여러 소스 기능).
        local = value_file.replace("$values/", "", 1)
        args += ["-f", str(ROOT / local)]
    inline = helm.get("valuesObject")
    if inline:
        path = workdir / f"inline-{len(list(workdir.iterdir()))}.yaml"
        path.write_text(yaml.safe_dump(inline), encoding="utf-8")
        args += ["-f", str(path)]
    return args


def render_application(app: Doc) -> list[Doc]:
    """Application 하나가 클러스터에 반영할 리소스 목록."""
    spec = app["spec"]
    name = app["metadata"]["name"]
    namespace = spec["destination"]["namespace"]
    sources = spec.get("sources") or [spec["source"]]
    docs: list[Doc] = []
    with tempfile.TemporaryDirectory() as tmp:
        workdir = Path(tmp)
        for source in sources:
            release = source.get("helm", {}).get("releaseName", name)
            common = [release, "--namespace", namespace, *_value_args(source, workdir)]
            if source.get("helm", {}).get("skipTests"):
                common.append("--skip-tests")
            if "chart" in source:
                repo, chart, version = source["repoURL"], source["chart"], source["targetRevision"]
                if "://" not in repo or repo.startswith("oci://"):
                    location = [f"oci://{repo.removeprefix('oci://')}/{chart}"]
                else:
                    location = [chart, "--repo", repo]
                docs += _load(_helm(common[0], *location, "--version", version, *common[1:]))
            elif "path" in source:
                path = ROOT / source["path"]
                if (path / "Chart.yaml").is_file():
                    docs += _load(_helm(common[0], str(path), *common[1:]))
                else:
                    # Argo CD의 directory.include와 exclude(파일 이름 무늬 하나)를 따른다.
                    directory = source.get("directory", {})
                    include, exclude = directory.get("include"), directory.get("exclude")
                    for file in sorted(path.rglob("*.yaml")):
                        if include and not fnmatch.fnmatch(file.name, include):
                            continue
                        if exclude and fnmatch.fnmatch(file.name, exclude):
                            continue
                        docs += _load(file.read_text(encoding="utf-8"))
    return docs


def render_argocd() -> list[Doc]:
    """up.sh가 직접 설치하는 Argo CD. Application으로 선언되지 않아 따로 렌더링한다."""
    chart = tomllib.loads((ROOT / "platform/argocd/chart.toml").read_text(encoding="utf-8"))
    values = str(ROOT / "environments/local/argocd.values.yaml")
    location = [chart["chart"], "--repo", chart["repo"], "--version", chart["version"]]
    return _load(_helm("argocd", *location, "--namespace", "argocd", "-f", values))


@functools.cache
def rendered() -> tuple[Doc, ...]:
    """모든 구성 요소의 리소스. 차트를 내려받으므로 한 번만 렌더링한다."""
    docs: list[Doc] = render_argocd()
    for app in applications():
        docs += render_application(app)
    return tuple(docs)


def _pod_containers(doc: Doc) -> list[Container]:
    kind, name = doc["kind"], doc["metadata"]["name"]
    spec = doc.get("spec", {})
    pod = spec.get("template", {}).get("spec", {})
    replicas = int(spec.get("replicas", 1)) if kind in {"Deployment", "StatefulSet"} else 1
    found = []
    for group in ("initContainers", "containers"):
        for container in pod.get(group, []):
            found.append(
                Container(
                    owner=f"{kind}/{name}",
                    name=container["name"],
                    image=container.get("image"),
                    resources=container.get("resources") or {},
                    replicas=replicas,
                    # 초기화 컨테이너는 끝나고 사라지므로 예산 합계에는 넣지 않는다.
                    long_running=kind in LONG_RUNNING and group == "containers",
                )
            )
    return found


def _strimzi_containers(doc: Doc) -> list[Container]:
    kind, name = doc["kind"], doc["metadata"]["name"]
    spec = doc.get("spec", {})
    if kind == "KafkaNodePool":
        return [
            Container(
                f"{kind}/{name}",
                "kafka",
                None,
                spec.get("resources") or {},
                int(spec["replicas"]),
                True,
            )
        ]
    if kind == "KafkaConnect":
        return [
            Container(
                f"{kind}/{name}",
                "connect",
                spec.get("image"),
                spec.get("resources") or {},
                int(spec["replicas"]),
                True,
            )
        ]
    found = []
    for operator, settings in (spec.get("entityOperator") or {}).items():
        if operator in {"topicOperator", "userOperator"}:
            resources = (settings or {}).get("resources") or {}
            found.append(Container(f"{kind}/{name}", operator, None, resources, 1, True))
    if "kafkaExporter" in spec:
        resources = (spec["kafkaExporter"] or {}).get("resources") or {}
        found.append(Container(f"{kind}/{name}", "kafkaExporter", None, resources, 1, True))
    return found


def _flink_containers(doc: Doc) -> list[Container]:
    """Flink 오퍼레이터가 만드는 JobManager와 TaskManager, 그리고 Pod 틀의 초기화 컨테이너."""
    spec = doc["spec"]
    owner = f"FlinkDeployment/{doc['metadata']['name']}"
    found = []
    for role in ("jobManager", "taskManager"):
        settings = spec.get(role) or {}
        resources = settings.get("resources") or {}
        replicas = int(settings.get("replicas", 1))
        found.append(Container(owner, role, spec.get("image"), resources, replicas, True))
    pod = (spec.get("podTemplate") or {}).get("spec", {})
    for init in pod.get("initContainers", []):
        resources = init.get("resources") or {}
        found.append(Container(owner, init["name"], init.get("image"), resources, 1, False))
    return found


def _postgres_container(doc: Doc) -> Container:
    """CloudNativePG가 만드는 PostgreSQL 인스턴스."""
    spec = doc["spec"]
    return Container(
        owner=f"Cluster/{doc['metadata']['name']}",
        name="postgres",
        image=spec.get("imageName"),
        resources=spec.get("resources") or {},
        replicas=int(spec.get("instances", 1)),
        long_running=True,
    )


def _clickhouse_containers(doc: Doc) -> list[Container]:
    """Altinity 오퍼레이터가 만드는 ClickHouse 서버. Pod 틀마다 클러스터의 호스트 수만큼 뜬다."""
    spec = doc["spec"]
    hosts = sum(
        int(cluster.get("layout", {}).get("shardsCount", 1))
        * int(cluster.get("layout", {}).get("replicasCount", 1))
        for cluster in spec["configuration"]["clusters"]
    )
    return [
        Container(
            owner=f"ClickHouseInstallation/{doc['metadata']['name']}",
            name=container["name"],
            image=container.get("image"),
            resources=container.get("resources") or {},
            replicas=hosts,
            long_running=True,
        )
        for template in spec.get("templates", {}).get("podTemplates", [])
        for container in template["spec"]["containers"]
    ]


def _prometheus_containers(doc: Doc, reloader: Doc) -> list[Container]:
    """Prometheus Operator가 만드는 수집기와, 그 옆에서 설정을 다시 읽히는 컨테이너.

    옆 컨테이너의 자원은 오퍼레이터의 실행 인자(--config-reloader-*)로 정해진다.
    """
    spec = doc["spec"]
    owner = f"Prometheus/{doc['metadata']['name']}"
    replicas = int(spec.get("replicas", 1))
    return [
        Container(
            owner, "prometheus", spec.get("image"), spec.get("resources") or {}, replicas, True
        ),
        Container(owner, "config-reloader", None, reloader, replicas, True),
    ]


def config_reloader_resources(docs: tuple[Doc, ...] | list[Doc]) -> Doc:
    """Prometheus Operator의 실행 인자에서 config-reloader의 자원 설정을 읽는다."""
    flags = {
        "--config-reloader-cpu-request": ("requests", "cpu"),
        "--config-reloader-memory-request": ("requests", "memory"),
        "--config-reloader-cpu-limit": ("limits", "cpu"),
        "--config-reloader-memory-limit": ("limits", "memory"),
    }
    found: Doc = {}
    for doc in docs:
        if doc.get("kind") != "Deployment":
            continue
        for container in doc["spec"]["template"]["spec"].get("containers", []):
            for arg in container.get("args") or []:
                flag, _, value = str(arg).partition("=")
                if flag in flags:
                    group, resource = flags[flag]
                    found.setdefault(group, {})[resource] = value
    return found


def containers(docs: tuple[Doc, ...] | list[Doc]) -> list[Container]:
    """선언에서 컨테이너를 모두 뽑는다."""
    found: list[Container] = []
    for doc in docs:
        kind = doc.get("kind")
        if kind in POD_TEMPLATE_KINDS:
            found += _pod_containers(doc)
        elif kind == "CronJob":
            job = {
                "kind": "Job",
                "metadata": doc["metadata"],
                "spec": doc["spec"]["jobTemplate"]["spec"],
            }
            found += _pod_containers(job)
        elif kind in {"Kafka", "KafkaNodePool", "KafkaConnect"}:
            found += _strimzi_containers(doc)
        elif kind == "FlinkDeployment":
            found += _flink_containers(doc)
        elif kind == "Cluster" and str(doc.get("apiVersion", "")).startswith("postgresql.cnpg.io/"):
            found.append(_postgres_container(doc))
        elif kind == "ClickHouseInstallation":
            found += _clickhouse_containers(doc)
        elif kind == "Prometheus":
            found += _prometheus_containers(doc, config_reloader_resources(docs))
    return found
