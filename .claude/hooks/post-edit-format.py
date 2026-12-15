#!/usr/bin/env python3
"""편집한 파일을 바로 포맷하고 lint하는 Claude Code PostToolUse hook.

포맷은 조용히 고친다. 자동으로 못 고치는 lint 오류가 남으면 종료 코드 2와 함께
오류를 stderr로 돌려줘서 에이전트가 같은 작업 안에서 고치게 한다.
도구가 설치되어 있지 않으면 아무것도 하지 않는다(관문은 CI다).

- 프로젝트 폴더 밖의 파일(임시 스크립트 등)은 건드리지 않는다.
- 오류 출력은 앞부분만 돌려준다. 긴 출력이 그대로 컨텍스트에 실리지 않게 하기 위해서다.

원본은 메인 레포(etl-project)에 있고 `scripts/harness.py sync`가 하위 레포에 복사한다.
"""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

MAX_OUTPUT_LINES = 20


def commands_for(path: Path) -> list[list[str]]:
    """파일 종류에 맞는 포맷·lint 명령을 돌려준다. 도구가 없으면 빈 목록이다."""
    if path.suffix == ".py" and shutil.which("ruff"):
        return [
            ["ruff", "format", "--quiet", str(path)],
            ["ruff", "check", "--fix", "--quiet", "--output-format", "concise", str(path)],
        ]
    return []


def in_project(path: Path) -> bool:
    """프로젝트 폴더 안의 파일인지 본다. 프로젝트 폴더를 모르면 안에 있다고 본다."""
    project_dir = os.environ.get("CLAUDE_PROJECT_DIR")
    if not project_dir:
        return True
    return path.resolve().is_relative_to(Path(project_dir).resolve())


def shorten(output: str) -> str:
    lines = output.strip().splitlines()
    if len(lines) <= MAX_OUTPUT_LINES:
        return "\n".join(lines) + "\n"
    rest = len(lines) - MAX_OUTPUT_LINES
    return "\n".join(lines[:MAX_OUTPUT_LINES]) + f"\n… {rest}줄 더 있다. 직접 돌려서 확인한다.\n"


def main() -> int:
    try:
        payload = json.load(sys.stdin)
    except json.JSONDecodeError:
        return 0
    raw = (payload.get("tool_input") or {}).get("file_path")
    if not raw:
        return 0
    path = Path(raw)
    if not path.is_file() or not in_project(path):
        return 0

    for command in commands_for(path):
        result = subprocess.run(command, capture_output=True, text=True, check=False)  # noqa: S603  # 고정된 도구 이름과 편집한 파일 경로만 넘긴다
        if result.returncode != 0:
            sys.stderr.write(f"{' '.join(command[:2])} 실패: {path}\n")
            sys.stderr.write(shorten(result.stdout + result.stderr))
            return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
