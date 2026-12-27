"""`up.sh`가 마지막에 "준비 완료"를 내는 판정의 검증(INFRA-R1).

Application 전체가 한 순간 Synced, Healthy여도 그 뒤 Pod가 재시작하며 상태가 다시 흔들릴 수 있다.
그래서 마지막 판정은 연속으로 참이어야 통과한다. `up.sh`의 마지막 대기 단계를 그대로 읽어,
그 함수를 `scripts/wait.sh`에서 불러 가짜 판정으로 돌린다.
"""

import shlex
import subprocess
from dataclasses import dataclass
from pathlib import Path

from tests.static.manifests import ROOT

UP = ROOT / "scripts/up.sh"
WAIT = ROOT / "scripts/wait.sh"
STREAK = 3


@dataclass(frozen=True, slots=True)
class Waited:
    returncode: int
    checks: int
    stderr: str


def final_wait_step() -> list[str]:
    """`up.sh`가 Application 전체를 기다리는 마지막 단계(함수, 설명, 판정)."""
    steps = [
        line.strip()
        for line in UP.read_text(encoding="utf-8").splitlines()
        if not line.startswith((" ", "#")) and line.strip().endswith(" all_ready")
    ]
    assert len(steps) == 1, steps
    return shlex.split(steps[0])


def wait_final(tmp_path: Path, answers: str, *, seconds_left: int = 600) -> Waited:
    """마지막 대기 단계를 판정 결과(`answers`, 0이 거짓)로 돌린다. 끝까지 쓰면 처음부터 쓴다."""
    function, description, _ = final_wait_step()
    (tmp_path / "scripts").mkdir()
    status = tmp_path / "scripts/status.sh"
    status.write_text("#!/bin/sh\necho status >&2\n", encoding="utf-8")
    status.chmod(0o755)
    script = f"""
set -euo pipefail
log() {{ printf '%s\\n' "$*" >&2; }}
source {shlex.quote(str(WAIT))}
answers={shlex.quote(answers)}
checks=0
fake_ready() {{
  local answer="${{answers:$((checks % ${{#answers}})):1}}"
  checks=$((checks + 1))
  [[ "$answer" != 0 ]]
}}
trap 'echo "checks=$checks"' EXIT
DEADLINE=$(($(date +%s) + {seconds_left}))
{shlex.quote(function)} {shlex.quote(description)} fake_ready
"""
    done = subprocess.run(  # noqa: S603  # 레포 안의 함수를 테스트가 정한 판정으로 돌린다
        ["bash", "-c", script],  # noqa: S607
        env={
            "PATH": "/usr/bin:/bin",
            "REPO_ROOT": str(tmp_path),
            "UP_TIMEOUT": str(seconds_left),
            "UP_POLL_INTERVAL": "0",
            "UP_READY_STREAK": str(STREAK),
        },
        capture_output=True,
        text=True,
        check=False,
    )
    checks = int(done.stdout.strip().rsplit("checks=", 1)[-1])
    return Waited(done.returncode, checks, done.stderr)


def test_infra_r1_ready_only_after_consecutive_successes(tmp_path: Path) -> None:
    """[INFRA-R1] 마지막 판정은 한 번이 아니라 정해 둔 횟수만큼 연속으로 참이어야 통과한다."""
    waited = wait_final(tmp_path, "1")

    assert waited.returncode == 0, waited.stderr
    assert waited.checks == STREAK


def test_infra_r1_ready_count_starts_over_when_state_flaps(tmp_path: Path) -> None:
    """[INFRA-R1] 연속으로 세는 도중 판정이 거짓이 되면 처음부터 다시 센다."""
    waited = wait_final(tmp_path, "110111")

    assert waited.returncode == 0, waited.stderr
    assert waited.checks == 6


def test_infra_r1_state_that_keeps_flapping_fails_at_the_timeout(tmp_path: Path) -> None:
    """[INFRA-R1] 참과 거짓을 오가며 끝내 연속으로 참이 되지 않으면 제한 시간에 실패한다."""
    waited = wait_final(tmp_path, "10", seconds_left=1)

    assert waited.returncode != 0
    assert "제한 시간(1초) 안에 준비되지 않음" in waited.stderr
    assert "status" in waited.stderr


def test_infra_r1_ready_streak_defaults_to_one_minute() -> None:
    """[INFRA-R1] 기본 연속 횟수는 5초 간격으로 12번(1분)이고 환경변수로 줄일 수 있다."""
    lines = UP.read_text(encoding="utf-8").splitlines()

    assert 'UP_READY_STREAK="${UP_READY_STREAK:-12}"' in lines
    assert "UP_POLL_INTERVAL=5" in lines
