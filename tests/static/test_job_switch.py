"""스트리밍 잡 셋을 빼고 띄우는 길의 검증.

GitHub 러너(4 vCPU, 16GB)에는 잡 셋까지의 요청 합이 들어가지 않는다. 야간 검사는
잡 셋을 빼고 띄우고, 잡 셋(INFRA-R16, R23)은 자원이 되는 곳에서 따로 돌린다.
"""

import os
import stat
import subprocess
from pathlib import Path

from tests.static import manifests
from tests.static.manifests import ROOT

JOBS = {"bronze-behavior", "silver-behavior", "gold-behavior", "silver-products"}
OFF = "streamingJobs.enabled=false"
UP = ROOT / "scripts/up.sh"

# up.sh가 값 검사를 지나 실제 명령까지 가면 이 가짜가 99로 끝낸다.
FAKE = """#!/bin/sh
exit 99
"""


def names(docs: list[manifests.Doc]) -> set[str]:
    return {doc["metadata"]["name"] for doc in docs if doc.get("kind") == "Application"}


def test_streaming_jobs_are_deployed_unless_switched_off() -> None:
    """값을 주지 않으면 잡 셋이 반영 대상에 있다."""
    assert names(manifests.template(manifests.ROOT_CHART)) >= JOBS


def test_switching_jobs_off_removes_only_the_job_applications() -> None:
    """잡 셋을 끄면 잡과, 같은 저장소의 이미지로 뜨는 변경 수집 커넥터만 빠진다."""
    everything = names(manifests.template(manifests.ROOT_CHART))

    without_jobs = names(manifests.template(manifests.ROOT_CHART, OFF))

    assert without_jobs == everything - JOBS - {"cdc"}


def test_root_application_hands_the_switch_down() -> None:
    """루트 Application은 받은 값을 구성 요소 목록으로 내려 준다."""
    (root,) = manifests.template(ROOT / "argocd/root", OFF)

    given = root["spec"]["source"]["helm"]["parameters"]

    assert {"name": "streamingJobs.enabled", "value": "false"} in given


def test_up_hands_the_switch_to_the_root_application_and_skips_the_images() -> None:
    """`up.sh`는 값을 루트 Application에 넘기고, 잡 셋을 뺄 때는 이미지를 채우지 않는다."""
    lines = UP.read_text(encoding="utf-8").splitlines()

    assert any('--set "streamingJobs.enabled=$STREAMING_JOBS"' in line for line in lines)
    guard = lines.index('if [[ "$STREAMING_JOBS" == true ]]; then')
    (fill,) = [i for i, line in enumerate(lines) if line.endswith('"$REPO_ROOT/scripts/images.sh"')]
    assert guard < fill < lines.index("fi", guard)


def test_up_refuses_a_switch_value_it_does_not_know(tmp_path: Path) -> None:
    """true, false가 아닌 값이면 아무것도 하기 전에 실패한다."""
    for name in ("git", "kind", "helm", "kubectl"):
        (tmp_path / name).write_text(FAKE, encoding="utf-8")
        (tmp_path / name).chmod((tmp_path / name).stat().st_mode | stat.S_IXUSR)

    done = subprocess.run(  # noqa: S603  # 테스트가 정한 고정 명령만 넘긴다
        ["bash", str(UP)],  # noqa: S607
        env={**os.environ, "PATH": f"{tmp_path}:/usr/bin:/bin", "STREAMING_JOBS": "maybe"},
        capture_output=True,
        text=True,
        check=False,
    )

    assert done.returncode == 1
    assert "STREAMING_JOBS" in done.stderr
