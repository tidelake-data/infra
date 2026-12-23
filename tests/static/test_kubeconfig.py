"""사용자의 kubeconfig를 클러스터와 맞추는 동작의 검증(INFRA-R1). kind와 kubectl은 흉내 낸다.

스크립트는 이 레포 전용 kubeconfig로 일한다. 클러스터를 다시 만들면 인증서가 바뀌므로,
사용자가 평소 쓰는 kubeconfig에도 같은 접속 정보를 넣고, 지울 때는 뺀다.
"""

import os
import stat
import subprocess
from pathlib import Path

from tests.static.manifests import ROOT

CLUSTER_SH = ROOT / "scripts/cluster.sh"
REPO_KUBECONFIG = str(ROOT / ".local/kubeconfig")

# 어느 kubeconfig를 대상으로 불렸는지 남긴다.
FAKE = """#!/bin/sh
echo "$KUBECONFIG|$(basename "$0") $*" >>"$FAKE_LOG"
"""


def call(tmp_path: Path, function: str, env: dict[str, str]) -> list[str]:
    """가짜 kind, kubectl을 PATH 앞에 두고 cluster.sh의 함수 하나를 부른다."""
    fakes = tmp_path / "bin"
    fakes.mkdir()
    for name in ("kind", "kubectl"):
        (fakes / name).write_text(FAKE, encoding="utf-8")
        (fakes / name).chmod((fakes / name).stat().st_mode | stat.S_IXUSR)
    log = tmp_path / "calls.log"
    log.touch()
    # 테스트를 돌리는 셸의 kubeconfig 설정이 결과에 섞이지 않게 뺀다.
    base = {k: v for k, v in os.environ.items() if k not in ("KUBECONFIG", "USER_KUBECONFIG")}
    fake = {"PATH": f"{fakes}:{base['PATH']}", "FAKE_LOG": str(log), "HOME": str(tmp_path)}
    done = subprocess.run(  # noqa: S603  # 테스트가 정한 고정 명령만 넘긴다
        ["bash", "-c", f'source "{CLUSTER_SH}" && {function}'],  # noqa: S607
        env={**base, **fake, **env},
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    return log.read_text(encoding="utf-8").splitlines()


def test_infra_r1_cluster_is_exported_to_the_default_kubeconfig(tmp_path: Path) -> None:
    """[INFRA-R1] 띄우면 사용자의 기본 kubeconfig에도 클러스터의 접속 정보가 들어간다."""
    calls = call(tmp_path, "sync_user_kubeconfig", {})

    assert calls == [f"{tmp_path}/.kube/config|kind export kubeconfig --name tidelake"]


def test_infra_r1_cluster_is_exported_to_the_kubeconfig_the_user_points_at(tmp_path: Path) -> None:
    """[INFRA-R1] 사용자가 KUBECONFIG로 다른 파일을 쓰고 있으면 그 파일에 넣는다."""
    calls = call(tmp_path, "sync_user_kubeconfig", {"KUBECONFIG": "/somewhere/else"})

    assert calls == ["/somewhere/else|kind export kubeconfig --name tidelake"]


def test_infra_r1_repo_kubeconfig_is_not_exported_twice(tmp_path: Path) -> None:
    """[INFRA-R1] 사용자의 kubeconfig가 이 레포 전용 파일이면 다시 쓰지 않는다."""
    calls = call(tmp_path, "sync_user_kubeconfig", {"KUBECONFIG": REPO_KUBECONFIG})

    assert calls == []


def test_infra_r1_cluster_is_removed_from_the_user_kubeconfig(tmp_path: Path) -> None:
    """[INFRA-R1] 지우면 사용자의 kubeconfig에서 클러스터의 접속 정보를 뺀다."""
    calls = call(tmp_path, "forget_user_kubeconfig", {})

    user = f"{tmp_path}/.kube/config"
    assert calls == [
        f"{user}|kubectl config delete-context kind-tidelake",
        f"{user}|kubectl config delete-cluster kind-tidelake",
        f"{user}|kubectl config delete-user kind-tidelake",
    ]


def test_infra_r1_scripts_keep_the_user_kubeconfig_in_step() -> None:
    """[INFRA-R1] `up.sh`는 클러스터를 확인한 뒤 맞추고, `down.sh`는 지운 뒤 뺀다."""
    up = (ROOT / "scripts/up.sh").read_text(encoding="utf-8").splitlines()
    down = (ROOT / "scripts/down.sh").read_text(encoding="utf-8").splitlines()

    assert up.index("sync_user_kubeconfig") == up.index("ensure_cluster") + 1
    assert "forget_user_kubeconfig" in down
