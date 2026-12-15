"""guard-secrets.py 판정 사례 테스트.

실행: `python3 -m unittest discover -s .claude/hooks/tests` (표준 라이브러리만 쓴다).
실제 값 파일은 읽지 않는다. 임시 폴더에 가짜 값 파일을 만들어 판정만 확인한다.
"""

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HOOK_PATH = Path(__file__).resolve().parent.parent / "guard-secrets.py"
_spec = importlib.util.spec_from_file_location("guard_secrets", HOOK_PATH)
assert _spec is not None
assert _spec.loader is not None
guard = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(guard)

VALUE_FILE = ".env"
FAKE_LINE = "FAKE_TOKEN=not-a-real-secret\n"


def make_tree(root: Path) -> None:
    """어제 사고가 난 docs 레포와 비슷한 구조를 만든다."""
    files = {
        "AGENTS.md": "# agents\n",
        "docs/a.md": "harbor\n",
        "scripts/run.sh": "echo harbor\n",
        "src/app.py": "print('harbor')\n",
        "local/docker-compose.yml": "services: {}\n",
        f"local/{VALUE_FILE}": FAKE_LINE,
        f"local/{VALUE_FILE}.example": "FAKE_TOKEN=\n",
        "clean/readme.md": "harbor\n",
        f"clean/{VALUE_FILE}.example": "FAKE_TOKEN=\n",
        f"deep/a/b/c/{VALUE_FILE}.local": FAKE_LINE,
        "node_modules/pkg/index.js": "x\n",
        f"node_modules/pkg/{VALUE_FILE}": FAKE_LINE,
    }
    for rel, text in files.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)


class TreeCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name).resolve()
        make_tree(self.root)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def verdict(self, command: str, cwd: Path | None = None) -> str | None:
        return guard.find_violation(command, cwd=str(cwd or self.root))


class RecursiveReadBlockedTest(TreeCase):
    """대상 폴더 아래 실제 값 파일을 읽게 되는 명령은 막는다."""

    def test_yesterdays_grep(self) -> None:
        assert self.verdict('grep -rn "Harbor\\|harbor" docs AGENTS.md local scripts')

    def test_grep_variants(self) -> None:
        commands = [
            "grep -r foo .",
            "grep -R foo",
            "grep --recursive foo local",
            "grep -rin foo local/",
            "grep -d recurse foo local",
            "grep --directories=recurse foo local",
            "egrep -r foo local",
            "grep -r -e foo -e bar local",
            "grep -rn foo --include='*' local",
            "grep -rn foo --exclude='*.md' local",
            "grep -rn foo --exclude-dir=docs .",
            "grep -r foo deep",
            "grep -r foo {root}/local",
            "cd local && grep -rn foo .",
            "cd local; grep -rn foo",
            "bash -c 'grep -r foo local'",
            "sudo grep -r foo local",
            "LC_ALL=C grep -r foo local",
            "grep -r foo local | head -5",
        ]
        for command in commands:
            with self.subTest(command=command):
                assert self.verdict(command.replace("{root}", str(self.root)))

    def test_ripgrep_reading_hidden_files(self) -> None:
        commands = [
            "rg --hidden foo",
            "rg --hidden foo local",
            "rg -. foo local",
            "rg -uu foo",
            "rg -u -u foo local",
            "rg -uuu foo local",
            "rg --unrestricted --unrestricted foo local",
            "rg --hidden --no-ignore foo local",
            "rg --hidden -g '*.md' -g '*' foo local",
            "rg -g '*' foo local",
        ]
        for command in commands:
            with self.subTest(command=command):
                assert self.verdict(command)

    def test_other_searchers(self) -> None:
        commands = [
            "ag --hidden foo local",
            "ag -u foo local",
            "ack foo local",
            "git grep --untracked --no-exclude-standard foo",
            "git grep --no-index foo local",
        ]
        for command in commands:
            with self.subTest(command=command):
                assert self.verdict(command)

    def test_find_and_xargs_reading_contents(self) -> None:
        commands = [
            "find local -type f -exec cat {} +",
            "find . -type f -exec grep -H foo {} \\;",
            "find local -name '*' -execdir head {} +",
            "find . -type f -print0 | xargs -0 grep foo",
            "find local -type f | xargs cat",
            "find . -type f | xargs -n 1 -I {} head {}",
            "find . -path ./docs -prune -o -type f -exec cat {} +",
            "git -C local grep --untracked foo",
            "bash <<'EOF'\ngrep -r foo local\nEOF",
        ]
        for command in commands:
            with self.subTest(command=command):
                assert self.verdict(command)

    def test_globs_reaching_hidden_files(self) -> None:
        commands = [
            "cat local/.*",
            "head -n 5 local/.e*",
            "tail local/.[e]nv",
            "grep foo local/.*",
            "cat deep/*/*/*/.*",
        ]
        for command in commands:
            with self.subTest(command=command):
                assert self.verdict(command)

    def test_quoted_secret_name(self) -> None:
        assert self.verdict('cat "local/.e"nv')

    def test_archives_and_diffs(self) -> None:
        commands = [
            "tar -cf - local",
            "tar czf - local | base64",
            "tar -cvf out.tar local",
            "zip -r - local",
            "zip -r out.zip local",
            "diff -r local clean",
        ]
        for command in commands:
            with self.subTest(command=command):
                assert self.verdict(command)

    def test_message_explains_how_to_exclude(self) -> None:
        reason = self.verdict("grep -rn foo local")
        assert reason is not None
        assert "--exclude=" in reason
        assert "local/.env" in reason


class RecursiveReadAllowedTest(TreeCase):
    """값 파일을 읽지 않는 정상 작업은 통과시킨다."""

    def test_grep_without_secret_files(self) -> None:
        commands = [
            'grep -rn foo --include="*.md" docs local',
            "grep -rn foo docs local --include='*.yml' --include='*.md'",
            "grep -rn foo src",
            "grep -rn foo clean",
            "grep -rn foo --exclude='.env*' local",
            'grep -rn foo --exclude=".env*" .',
            "grep -rn foo --exclude=.env --exclude=.env.local .",
            "grep -rn foo --exclude-dir=local --exclude-dir=deep .",
            "grep -rn foo node_modules/pkg/index.js",
            "grep -n foo local/docker-compose.yml",
            "grep foo docs/*",
            "cd src && grep -rn foo .",
            "grep -rn foo missing-dir",
        ]
        for command in commands:
            with self.subTest(command=command):
                assert self.verdict(command) is None

    def test_ripgrep_defaults_skip_hidden(self) -> None:
        commands = [
            "rg foo",
            "rg -n foo local",
            "rg -u foo local",
            "rg --no-ignore foo local",
            "rg --hidden -g '!.env*' foo local",
            "rg -uu --glob='!.env*' foo",
            "rg --hidden -g '*.md' foo local",
            "rg --hidden -t py foo",
            "rg --hidden --type=yaml foo local",
            "rg --files --hidden local",
        ]
        for command in commands:
            with self.subTest(command=command):
                assert self.verdict(command) is None

    def test_other_searchers_allowed(self) -> None:
        commands = [
            "git grep foo",
            "git grep -n foo -- local",
            "git -C local grep foo",
            "ag foo local",
            "ack --ignore-file=match:.env foo local",
        ]
        for command in commands:
            with self.subTest(command=command):
                assert self.verdict(command) is None

    def test_find_listing_or_filtered(self) -> None:
        commands = [
            "find . -name '.env*'",
            "find local -type f",
            "find local -name '*.yml' -exec grep foo {} +",
            "find local -type f ! -name '.env*' -exec cat {} +",
            "find local -type f -not -name '.env*' | xargs cat",
            "find src -type f | xargs grep foo",
            "find src docs -type f -exec cat {} +",
            "cat > notes.txt <<'EOF'\ngrep -r foo local\nEOF",
            "ls -la local",
        ]
        for command in commands:
            with self.subTest(command=command):
                assert self.verdict(command) is None

    def test_safe_files_and_globs(self) -> None:
        commands = [
            "cat local/.env.example",
            "cat clean/*",
            "cat local/*",
            "tar -cf - --exclude='.env*' local",
            "zip -r out.zip local --exclude '*.env*'",
            "diff -r src docs",
            "docker compose --env-file local/.env up -d",
        ]
        for command in commands:
            with self.subTest(command=command):
                assert self.verdict(command) is None


class ScanLimitTest(TreeCase):
    """탐색 상한에 걸리면 막고, 값 파일을 제외한 명령은 탐색 없이 통과시킨다."""

    def setUp(self) -> None:
        super().setUp()
        self._saved = guard.SCAN_MAX_ENTRIES
        guard.SCAN_MAX_ENTRIES = 3
        big = self.root / "big"
        big.mkdir()
        for index in range(10):
            (big / f"f{index}.txt").write_text("x\n")

    def tearDown(self) -> None:
        guard.SCAN_MAX_ENTRIES = self._saved
        super().tearDown()

    def test_limit_blocks(self) -> None:
        reason = self.verdict("grep -r foo big")
        assert reason is not None
        assert "--exclude=" in reason

    def test_excluded_command_skips_scan(self) -> None:
        assert self.verdict("grep -r --exclude='.env*' foo big") is None


class ExistingRulesTest(unittest.TestCase):
    """기존에 막던 형태는 계속 막는다."""

    def test_still_blocked(self) -> None:
        commands = [
            "cat local/.env",
            "cat .env.local",
            "grep FOO repos/ai/.env.production",
            "kubectl get secret app -o yaml",
            "kubectl -n etl get secrets",
            "kubectl -n etl exec pod -- sh",
            "docker compose config",
            "docker inspect api",
            "docker inspect --format '{{json .Config}}' api",
            "docker exec api env",
            "docker compose exec api printenv",
        ]
        for command in commands:
            with self.subTest(command=command):
                assert guard.find_violation(command)

    def test_still_allowed(self) -> None:
        commands = [
            "cat .env.example",
            "docker compose --env-file local/.env up -d",
            "docker compose config --services",
            "docker inspect --format '{{.State.Health.Status}}' api",
            "echo $NODE_ENV && node -e 'process.env.X'",
            "kubectl -n etl get pods",
        ]
        for command in commands:
            with self.subTest(command=command):
                assert guard.find_violation(command) is None


class MainEntryTest(TreeCase):
    """hook 입력의 cwd를 기준으로 판정하고 막으면 종료 코드 2를 돌려준다."""

    def run_hook(self, command: str) -> subprocess.CompletedProcess[str]:
        payload = {"tool_input": {"command": command}, "cwd": str(self.root)}
        return subprocess.run(  # noqa: S603  # 테스트 대상 hook을 현재 인터프리터로 실행한다
            [sys.executable, str(HOOK_PATH)],
            input=json.dumps(payload),
            capture_output=True,
            text=True,
            check=False,
        )

    def test_blocks_using_payload_cwd(self) -> None:
        result = self.run_hook("grep -rn foo local")
        assert result.returncode == 2
        assert "비밀값 노출 차단" in result.stderr

    def test_allows_using_payload_cwd(self) -> None:
        result = self.run_hook("grep -rn foo src")
        assert result.returncode == 0


if __name__ == "__main__":
    unittest.main()
