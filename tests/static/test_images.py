"""새 클러스터의 저장소를 채우는 스크립트의 검증(INFRA-R23). 저장소와 Docker는 흉내 낸다.

스크립트가 부르는 바깥 명령(kubectl, curl, docker)을 가짜로 바꿔 PATH 앞에 두고,
streaming 레포는 임시 폴더에 진짜 git 레포로 만든다.
"""

import os
import stat
import subprocess
from dataclasses import dataclass
from pathlib import Path

import pytest

from tests.static.manifests import ROOT

SCRIPT = ROOT / "scripts/images.sh"
REPOSITORY = "localhost:8444/tidelake/streaming"

KUBECTL = """#!/bin/sh
# Secret의 값(base64)을 돌려준다.
printf 'ZmFrZQ=='
"""
CURL = """#!/bin/sh
# 토큰 요청에는 토큰을, 이미지 조회에는 정해 둔 상태 코드를 돌려준다.
case "$*" in
  *service/token*) printf '{"token": "fake-token"}' ;;
  *) printf '%s' "$FAKE_MANIFEST_STATUS" ;;
esac
"""
DOCKER = """#!/bin/sh
echo "$*" >>"$FAKE_DOCKER_LOG"
[ "$1" = "$FAKE_DOCKER_FAILS" ] && exit 1
exit 0
"""
GRADLEW = """#!/bin/sh
echo "gradlew $*" >>"$FAKE_DOCKER_LOG"
"""


@dataclass(frozen=True, slots=True)
class Outcome:
    returncode: int
    stderr: str
    calls: list[str]
    commit: str


def executable(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


def git(repo: Path, *args: str) -> str:
    identity = ["-c", "user.name=test", "-c", "user.email=test@example.com"]
    done = subprocess.run(  # noqa: S603  # 테스트가 정한 고정 명령만 넘긴다
        ["git", "-C", str(repo), *identity, *args],  # noqa: S607
        capture_output=True,
        text=True,
        check=True,
    )
    return done.stdout.strip()


def fill(
    tmp_path: Path, manifest_status: str, docker_fails: str = "", certs_dir: Path | None = None
) -> Outcome:
    """가짜 환경에서 스크립트를 한 번 돌린다."""
    streaming = tmp_path / "streaming"
    streaming.mkdir()
    git(streaming, "init", "--quiet")
    executable(streaming / "gradlew", GRADLEW)
    (streaming / "Dockerfile").write_text("FROM scratch\n", encoding="utf-8")
    git(streaming, "add", ".")
    git(streaming, "commit", "--quiet", "--message", "fixture")
    commit = git(streaming, "rev-parse", "HEAD")
    images = tmp_path / "images.yaml"
    images.write_text(f"images:\n  streaming: {commit}\n", encoding="utf-8")
    fakes = tmp_path / "bin"
    fakes.mkdir()
    for name, text in (("kubectl", KUBECTL), ("curl", CURL), ("docker", DOCKER)):
        executable(fakes / name, text)
    log = tmp_path / "calls.log"
    log.touch()

    done = subprocess.run(  # noqa: S603  # 레포 안의 스크립트를 가짜 명령과 함께 돌린다
        [str(SCRIPT)],
        capture_output=True,
        text=True,
        check=False,
        env={
            **os.environ,
            "PATH": f"{fakes}{os.pathsep}{os.environ['PATH']}",
            "IMAGES_FILE": str(images),
            "STREAMING_DIR": str(streaming),
            "CONTRACTS_DIR": str(tmp_path),
            "FAKE_MANIFEST_STATUS": manifest_status,
            "FAKE_DOCKER_FAILS": docker_fails,
            "FAKE_DOCKER_LOG": str(log),
            "DOCKER_CERTS_DIR": str(certs_dir) if certs_dir else "",
        },
    )
    calls = log.read_text(encoding="utf-8").splitlines()
    return Outcome(done.returncode, done.stderr, calls, commit)


def test_infra_r23_image_already_in_the_registry_is_not_built_again(tmp_path: Path) -> None:
    """[INFRA-R23] 고정한 커밋의 이미지가 저장소에 있으면 빌드하지 않는다."""
    outcome = fill(tmp_path, manifest_status="200")

    assert outcome.returncode == 0, outcome.stderr
    assert not [call for call in outcome.calls if call.startswith(("build", "push", "gradlew"))]


def test_infra_r23_missing_image_is_built_from_the_pinned_commit_and_pushed(
    tmp_path: Path,
) -> None:
    """[INFRA-R23] 저장소에 없으면 그 커밋의 jar와 이미지를 만들어 커밋 해시 태그로 올린다."""
    outcome = fill(tmp_path, manifest_status="404")
    image = f"{REPOSITORY}:{outcome.commit}"

    assert outcome.returncode == 0, outcome.stderr
    steps = [call.split()[0] for call in outcome.calls]
    assert steps == ["login", "gradlew", "build", "push"]
    assert "shadowJar" in outcome.calls[1]
    assert f"--tag {image}" in outcome.calls[2]
    assert outcome.calls[3].endswith(f" {image}")


def test_infra_r23_login_does_not_put_the_password_on_the_command_line(tmp_path: Path) -> None:
    """[INFRA-R23] 저장소 로그인은 비밀번호를 명령 인자로 넘기지 않는다."""
    outcome = fill(tmp_path, manifest_status="404")

    login = next(call for call in outcome.calls if call.startswith("login"))
    assert "--password-stdin" in login
    assert "fake" not in login.replace("--username fake", "")


@pytest.mark.parametrize("failing", ["build", "push"])
def test_infra_r23_failure_names_the_image_and_exits_nonzero(tmp_path: Path, failing: str) -> None:
    """[INFRA-R23] 이미지를 올리지 못하면 어느 이미지인지 출력하고 실패로 끝난다."""
    outcome = fill(tmp_path, manifest_status="404", docker_fails=failing)

    assert outcome.returncode != 0
    assert f"{REPOSITORY}:{outcome.commit}" in outcome.stderr


def test_infra_r23_unexpected_registry_answer_is_a_failure_not_a_rebuild(tmp_path: Path) -> None:
    """[INFRA-R23] 저장소가 있음·없음이 아닌 답(인증 실패 등)을 하면 빌드하지 않고 실패한다."""
    outcome = fill(tmp_path, manifest_status="401")

    assert outcome.returncode != 0
    assert not [call for call in outcome.calls if call.startswith(("build", "push"))]


def test_infra_r23_registry_ca_is_given_to_docker_before_the_push(tmp_path: Path) -> None:
    """[INFRA-R23] Docker의 인증서 폴더를 알려 주면 올리기 전에 저장소의 CA를 그 안에 둔다."""
    certs = tmp_path / "certs.d"
    certs.mkdir()

    outcome = fill(tmp_path, manifest_status="404", certs_dir=certs)

    assert outcome.returncode == 0, outcome.stderr
    # 가짜 kubectl이 돌려주는 값(base64 "ZmFrZQ==")을 푼 내용이다.
    assert (certs / "localhost:8444" / "ca.crt").read_text(encoding="utf-8") == "fake"


def test_infra_r23_docker_certs_are_left_alone_when_no_folder_is_given(tmp_path: Path) -> None:
    """[INFRA-R23] 인증서 폴더를 알려 주지 않으면 Docker의 설정을 건드리지 않는다."""
    outcome = fill(tmp_path, manifest_status="404")

    assert outcome.returncode == 0, outcome.stderr
    assert not list(tmp_path.rglob("ca.crt"))
