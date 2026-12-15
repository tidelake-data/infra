#!/usr/bin/env python3
"""하위 레포가 스스로 돌리는 하네스 검사. 메인 레포 없이 이 파일만으로 동작한다.

- `.harness.lock`에 적힌 배포 파일이 레포 안에서 고쳐지지 않았는지(sha256) 확인한다.
- `CLAUDE.md`가 줄 수 상한을 넘지 않는지 확인한다.
- 커버리지 하한이 메인 레포가 정한 값보다 낮아지지 않았는지, 분기 측정이 빠지지 않았는지 확인한다.

배포 파일을 바꾸려면 메인 레포(etl-project)의 원본을 고치고 `scripts/harness.py sync`를 돌린다.
"""

import hashlib
import json
import re
import sys
from pathlib import Path

LOCK_NAME = ".harness.lock"
CLAUDE_MD_MAX_LINES = 70


def check(root: Path) -> list[str]:
    """문제 목록을 돌려준다. 비어 있으면 통과다."""
    problems: list[str] = []
    lock_path = root / LOCK_NAME
    if not lock_path.is_file():
        return [f"{LOCK_NAME}이 없다. 메인 레포에서 `scripts/harness.py sync`를 돌린다."]

    lock = json.loads(lock_path.read_text(encoding="utf-8"))
    for rel, expected in sorted(lock["files"].items()):
        target = root / rel
        if not target.is_file():
            problems.append(f"배포 파일이 없다: {rel}")
            continue
        actual = hashlib.sha256(target.read_bytes()).hexdigest()
        if actual != expected:
            problems.append(f"배포 파일이 레포 안에서 바뀌었다: {rel}")

    coverage_min = lock.get("floors", {}).get("coverage_min")
    if coverage_min is not None:
        problems.extend(check_coverage_floor(root, coverage_min))

    claude_md = root / "CLAUDE.md"
    if claude_md.is_file():
        lines = len(claude_md.read_text(encoding="utf-8").splitlines())
        if lines > CLAUDE_MD_MAX_LINES:
            problems.append(f"CLAUDE.md가 {lines}줄이다(상한 {CLAUDE_MD_MAX_LINES}줄).")
    else:
        problems.append("CLAUDE.md가 없다.")
    return problems


def check_coverage_floor(root: Path, coverage_min: int) -> list[str]:
    """pytest 설정의 커버리지 하한이 기준 이상이고 분기까지 재는지 본다."""
    pyproject = root / "pyproject.toml"
    text = pyproject.read_text(encoding="utf-8") if pyproject.is_file() else ""
    found = re.search(r"--cov-fail-under=(\d+)", text)
    if found is None:
        return [f"커버리지 하한 설정(--cov-fail-under)이 없다(기준 {coverage_min}%)."]
    problems: list[str] = []
    if int(found.group(1)) < coverage_min:
        problems.append(f"커버리지 하한이 {found.group(1)}%로 기준 {coverage_min}%보다 낮다.")
    if "--cov-branch" not in text:
        problems.append("커버리지에서 분기 측정(--cov-branch)이 빠졌다.")
    return problems


def main() -> int:
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path.cwd()
    problems = check(root)
    for problem in problems:
        print(f"[harness] {problem}", file=sys.stderr)
    if not problems:
        print("[harness] 통과")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
