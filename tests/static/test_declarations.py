"""선언만 보고 판정할 수 있는 요구사항(INFRA-R4, R8, R9, R10, R14)을 검증한다."""

import os
import re
import subprocess
import tomllib
from pathlib import Path

import pytest
import yaml

from tests.static import manifests
from tests.static.manifests import ROOT

MEMORY_BUDGET_BYTES = 13 * 2**30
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
    """[INFRA-R8] 계속 떠 있는 컨테이너의 메모리 상한 합이 6.5GiB 이하다."""
    running = [c for c in manifests.containers(manifests.rendered()) if c.long_running]

    total = sum((c.memory_limit_bytes or 0) * c.replicas for c in running)

    assert total <= MEMORY_BUDGET_BYTES, f"합계 {total / 2**30:.2f}GiB"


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


def flink_deployments() -> list[manifests.Doc]:
    found = [doc for doc in manifests.rendered() if doc.get("kind") == "FlinkDeployment"]
    assert found, "FlinkDeployment 선언이 없다"
    return found


def test_infra_r16_streaming_job_image_is_pinned_to_a_commit() -> None:
    """[INFRA-R16] 스트리밍 잡의 이미지 태그는 streaming 레포의 40자 커밋 해시다."""
    for deployment in flink_deployments():
        repository, _, tag = deployment["spec"]["image"].rpartition(":")
        assert repository == "ghcr.io/tidelake-data/streaming"
        assert re.fullmatch(r"[0-9a-f]{40}", tag), deployment["spec"]["image"]


def test_infra_r16_streaming_job_survives_restarts_without_losing_position() -> None:
    """[INFRA-R16] 잡은 상태를 오브젝트 스토리지에 두고 마지막 상태에서 이어 간다."""
    for deployment in flink_deployments():
        config = deployment["spec"]["flinkConfiguration"]
        assert config["execution.checkpointing.dir"].startswith("s3://flink-state/")
        assert config["high-availability.storageDir"].startswith("s3://flink-state/")
        assert deployment["spec"]["job"]["upgradeMode"] == "last-state"


def test_infra_r14_streaming_job_reads_every_credential_from_secrets() -> None:
    """[INFRA-R14] 잡의 비밀번호와 키는 모두 Secret 참조이고 값이 선언에 없다."""
    sensitive = re.compile(r"PASSWORD|SECRET|ACCESS_KEY|CLIENT_ID")
    for deployment in flink_deployments():
        pod = deployment["spec"]["podTemplate"]["spec"]
        env = [entry for container in pod["containers"] for entry in container.get("env", [])]
        guarded = [entry for entry in env if sensitive.search(entry["name"])]
        assert guarded, "비밀값 환경변수가 없다"
        for entry in guarded:
            assert "value" not in entry, entry["name"]
            assert "secretKeyRef" in entry["valueFrom"], entry["name"]
