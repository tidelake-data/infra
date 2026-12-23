"""로컬 클러스터가 `main`을 따라가는 길의 검증(변경 009).

`up.sh`는 기본으로 Application 전체가 `main`을 따라가게 띄우고, `REVISION`에 커밋을 주면
거기에 고정한다. 따라가는 대상의 커밋은 `scripts/revision.sh`가 구한다.
"""

import subprocess
from pathlib import Path

import yaml

from tests.static import manifests
from tests.static.manifests import ROOT, TEST_REVISION

REPO_URL = "https://github.com/tidelake-data/infra.git"
IMAGES = "environments/local/images.yaml"
GIT = ("git", "-c", "user.name=test", "-c", "user.email=test@example.invalid")


def git_revisions(docs: list[manifests.Doc]) -> set[str]:
    """Application들이 이 레포를 읽는 `targetRevision`의 집합(바깥 차트의 버전은 뺀다)."""
    found: set[str] = set()
    for doc in docs:
        if doc.get("kind") != "Application":
            continue
        spec = doc["spec"]
        for source in spec.get("sources") or [spec["source"]]:
            if source["repoURL"] == REPO_URL:
                found.add(source["targetRevision"])
    return found


def run(*command: str, cwd: Path) -> str:
    done = subprocess.run(  # noqa: S603  # 테스트가 정한 고정 명령만 넘긴다
        command, cwd=cwd, capture_output=True, text=True, check=True
    )
    return done.stdout.strip()


def commit(repo: Path, streaming: str) -> str:
    path = repo / IMAGES
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"streaming: {streaming}\n", encoding="utf-8")
    run(*GIT, "add", ".", cwd=repo)
    run(*GIT, "commit", "--quiet", "--no-gpg-sign", "-m", streaming, cwd=repo)
    return run("git", "rev-parse", "HEAD", cwd=repo)


def behind_checkout(tmp_path: Path) -> tuple[Path, Path, str]:
    """원격과, 원격보다 한 커밋 뒤처진 체크아웃, 원격 `main`의 최신 커밋."""
    remote, local = tmp_path / "remote", tmp_path / "local"
    remote.mkdir()
    run("git", "init", "--quiet", "--initial-branch=main", cwd=remote)
    commit(remote, "old")
    run("git", "clone", "--quiet", str(remote), str(local), cwd=tmp_path)
    return remote, local, commit(remote, "new")


def revision_sh(function: str, *, cwd: Path, revision: str, remote: Path) -> str:
    script = f'source "{ROOT}/scripts/revision.sh"; {function}'
    done = subprocess.run(  # noqa: S603  # 테스트가 정한 고정 명령만 넘긴다
        ["bash", "-c", script],  # noqa: S607
        cwd=cwd,
        env={"PATH": "/usr/bin:/bin", "REVISION": revision, "REPO_URL": str(remote)},
        capture_output=True,
        text=True,
        check=False,
    )
    return done.stdout.strip()


def test_infra_r24_applications_follow_main_by_default() -> None:
    """[INFRA-R24] 커밋을 주지 않으면 루트와 자식 Application이 전부 `main`을 따라간다."""
    root = manifests.template(ROOT / "argocd/root", revision=None)
    children = manifests.template(manifests.ROOT_CHART, revision=None)

    assert git_revisions(root) == {"main"}
    assert git_revisions(children) == {"main"}
    assert {"name": "revision", "value": "main"} in root[0]["spec"]["source"]["helm"]["parameters"]


def test_infra_r24_applications_are_pinned_when_a_commit_is_given() -> None:
    """[INFRA-R24] 커밋을 주면 루트와 자식 Application이 전부 그 커밋에 고정된다."""
    root = manifests.template(ROOT / "argocd/root")
    children = manifests.template(manifests.ROOT_CHART)

    assert git_revisions(root) == {TEST_REVISION}
    assert git_revisions(children) == {TEST_REVISION}


def test_infra_r24_up_follows_main_unless_a_revision_is_given() -> None:
    """[INFRA-R24] `up.sh`의 `REVISION` 기본값은 `main`이다."""
    lines = (ROOT / "scripts/up.sh").read_text(encoding="utf-8").splitlines()

    assert 'REVISION="${REVISION:-main}"' in lines


def test_infra_r2_target_of_a_branch_is_the_newest_remote_commit(tmp_path: Path) -> None:
    """[INFRA-R2] 브랜치를 따라갈 때 준비 판정의 기준은 원격 브랜치의 최신 커밋이다."""
    remote, local, newest = behind_checkout(tmp_path)

    target = revision_sh("target_commit", cwd=local, revision="main", remote=remote)

    assert target == newest
    assert target != run("git", "rev-parse", "HEAD", cwd=local)


def test_infra_r2_target_of_a_pinned_commit_is_that_commit(tmp_path: Path) -> None:
    """[INFRA-R2] 커밋에 고정하면 준비 판정의 기준은 그 커밋이다."""
    remote, local, _ = behind_checkout(tmp_path)

    target = revision_sh("target_commit", cwd=local, revision=TEST_REVISION, remote=remote)

    assert target == TEST_REVISION


def test_infra_r24_a_branch_the_remote_does_not_have_has_no_target(tmp_path: Path) -> None:
    """[INFRA-R24] 원격에 없는 브랜치는 대상 커밋이 없다(`up.sh`가 시작 전에 실패하는 근거)."""
    remote, local, _ = behind_checkout(tmp_path)

    target = revision_sh("target_commit", cwd=local, revision="nowhere", remote=remote)

    assert target == ""


def test_infra_r24_declared_files_come_from_the_target_not_the_checkout(tmp_path: Path) -> None:
    """[INFRA-R24] 이미지 커밋은 뒤처진 체크아웃이 아니라 따라가는 커밋의 선언에서 읽는다."""
    remote, local, newest = behind_checkout(tmp_path)

    declared = revision_sh(
        f"declared_file {newest} {IMAGES}", cwd=local, revision="main", remote=remote
    )

    assert declared == "streaming: new"
    assert (local / IMAGES).read_text(encoding="utf-8") == "streaming: old\n"


def test_infra_r24_up_fills_images_and_schemas_from_the_target() -> None:
    """[INFRA-R24] `up.sh`는 따라가는 커밋에서 꺼낸 선언을 이미지와 스키마 스크립트에 넘긴다."""
    text = (ROOT / "scripts/up.sh").read_text(encoding="utf-8")
    schemas = (ROOT / "scripts/register-schemas.sh").read_text(encoding="utf-8")

    assert (
        'IMAGES_FILE="$DECLARED_DIR/images.yaml" CONNECT_IMAGE_DIR="$DECLARED_DIR/connect-image"'
        in text
    )
    assert 'declared_file "$commit" connectors/connect-image/Dockerfile' in text
    assert (
        'CONTRACTS_LOCK="$DECLARED_DIR/contracts.lock" "$REPO_ROOT/scripts/register-schemas.sh"'
        in text
    )
    assert 'CONTRACTS_LOCK="${CONTRACTS_LOCK:-contracts.lock}"' in schemas


def test_infra_r24_nightly_check_pins_the_commit_under_test() -> None:
    """[INFRA-R24] 야간 워크플로는 `main`이 아니라 검사하는 커밋의 선언을 띄운다."""
    workflow = yaml.safe_load((ROOT / ".github/workflows/cluster.yml").read_text(encoding="utf-8"))

    assert workflow["jobs"]["cluster"]["env"]["REVISION"] == "${{ github.sha }}"


def test_infra_r25_argocd_checks_git_every_thirty_seconds() -> None:
    """[INFRA-R25] Argo CD가 git을 확인하는 주기는 30초이고 흔들림을 두지 않는다."""
    (config,) = [
        doc
        for doc in manifests.render_argocd()
        if doc.get("kind") == "ConfigMap" and doc["metadata"]["name"] == "argocd-cm"
    ]

    assert config["data"]["timeout.reconciliation"] == "30s"
    assert config["data"]["timeout.reconciliation.jitter"] == "0s"
