"""변경 수집 커넥터를 선언으로 멈추고 되돌리는 스위치의 검증(CDCOPS-R8, OBS-R11).

`CDC_CONNECTOR_STATE=stopped ./scripts/up.sh`가 루트 Application의 값으로 넘어가
`KafkaConnector`의 `spec.state`가 된다. 선언은 git에 있고 `kubectl`로 고치지 않는다.
"""

import os
import stat
import subprocess
from pathlib import Path

import pytest

from tests.static import manifests
from tests.static.manifests import ROOT

UP = ROOT / "scripts/up.sh"
CDC_CHART = ROOT / "platform/cdc"

# up.sh가 값 검사를 지나 실제 명령까지 가면 이 가짜가 99로 끝낸다.
FAKE = """#!/bin/sh
exit 99
"""


def connector_state(*settings: str) -> str:
    apps = manifests.template(manifests.ROOT_CHART, *settings)
    (cdc,) = [a for a in apps if a.get("kind") == "Application" and a["metadata"]["name"] == "cdc"]
    docs = manifests.render_application(cdc)
    (connector,) = [doc for doc in docs if doc.get("kind") == "KafkaConnector"]
    state: str = connector["spec"]["state"]
    return state


def test_cdcops_r8_connector_runs_unless_switched_off() -> None:
    """[CDCOPS-R8] 값을 주지 않으면 커넥터는 실행 상태로 선언된다."""
    assert connector_state() == "running"


def test_cdcops_r8_connector_can_be_stopped_by_declaration() -> None:
    """[CDCOPS-R8] 값을 stopped로 주면 커넥터가 멈춘 상태로 선언된다."""
    assert connector_state("cdc.connectorState=stopped") == "stopped"


@pytest.mark.parametrize("value", ["paused", "Running", ""])
def test_cdcops_r8_cdc_chart_refuses_a_state_it_does_not_know(value: str) -> None:
    """[CDCOPS-R8] running, stopped가 아닌 값이면 렌더링이 실패한다.

    paused는 복제 접속이 남아 실제 중단과 달라 받지 않는다.
    """
    with pytest.raises(RuntimeError, match="connectorState"):
        manifests.template(CDC_CHART, f"connectorState={value}", revision=None)


def test_cdcops_r8_root_application_hands_the_state_down() -> None:
    """[CDCOPS-R8] 루트 Application은 받은 값을 구성 요소 목록으로 내려 준다."""
    (root,) = manifests.template(ROOT / "argocd/root", "cdc.connectorState=stopped")

    given = root["spec"]["source"]["helm"]["parameters"]

    assert {"name": "cdc.connectorState", "value": "stopped"} in given


def test_cdcops_r8_up_hands_the_state_to_the_root_application() -> None:
    """[CDCOPS-R8] `up.sh`는 CDC_CONNECTOR_STATE를 루트 Application의 값으로 넘긴다."""
    text = UP.read_text(encoding="utf-8")

    assert '--set "cdc.connectorState=$CDC_CONNECTOR_STATE"' in text
    assert 'CDC_CONNECTOR_STATE="${CDC_CONNECTOR_STATE:-running}"' in text


def test_cdcops_r8_up_refuses_a_state_it_does_not_know(tmp_path: Path) -> None:
    """[CDCOPS-R8] running, stopped가 아닌 값이면 아무것도 하기 전에 실패한다."""
    for name in ("git", "kind", "helm", "kubectl"):
        (tmp_path / name).write_text(FAKE, encoding="utf-8")
        (tmp_path / name).chmod((tmp_path / name).stat().st_mode | stat.S_IXUSR)

    done = subprocess.run(  # noqa: S603  # 테스트가 정한 고정 명령만 넘긴다
        ["bash", str(UP)],  # noqa: S607
        env={**os.environ, "PATH": f"{tmp_path}:/usr/bin:/bin", "CDC_CONNECTOR_STATE": "paused"},
        capture_output=True,
        text=True,
        check=False,
    )

    assert done.returncode == 1
    assert "CDC_CONNECTOR_STATE" in done.stderr
