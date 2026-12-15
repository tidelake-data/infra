"""post-edit-format hook의 판정 사례."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HOOK = Path(__file__).resolve().parents[1] / "post-edit-format.py"


def run_hook(payload: object, project_dir: Path | None = None) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env.pop("CLAUDE_PROJECT_DIR", None)
    if project_dir is not None:
        env["CLAUDE_PROJECT_DIR"] = str(project_dir)
    return subprocess.run(  # noqa: S603  # 테스트 대상 hook을 현재 인터프리터로 실행한다
        [sys.executable, str(HOOK)],
        input=json.dumps(payload) if not isinstance(payload, str) else payload,
        capture_output=True,
        text=True,
        check=False,
        env=env,
    )


class PostEditFormatTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)

    def test_ignores_broken_input_and_missing_file(self) -> None:
        self.assertEqual(run_hook("not json").returncode, 0)
        self.assertEqual(run_hook({"tool_input": {}}).returncode, 0)
        missing = {"tool_input": {"file_path": str(self.tmp / "none.py")}}
        self.assertEqual(run_hook(missing).returncode, 0)

    def test_ignores_file_types_without_a_tool(self) -> None:
        target = self.tmp / "note.txt"
        target.write_text("x   =  1\n")
        self.assertEqual(run_hook({"tool_input": {"file_path": str(target)}}).returncode, 0)
        self.assertEqual(target.read_text(), "x   =  1\n")

    @unittest.skipUnless(shutil.which("ruff"), "ruff가 설치된 환경에서만 확인한다")
    def test_formats_python_file(self) -> None:
        target = self.tmp / "sample.py"
        target.write_text("x   =  1\n")
        self.assertEqual(run_hook({"tool_input": {"file_path": str(target)}}).returncode, 0)
        self.assertEqual(target.read_text(), "x = 1\n")

    @unittest.skipUnless(shutil.which("ruff"), "ruff가 설치된 환경에서만 확인한다")
    def test_reports_unfixable_lint_error(self) -> None:
        target = self.tmp / "broken.py"
        target.write_text("print(undefined_name)\n")
        result = run_hook({"tool_input": {"file_path": str(target)}})
        self.assertEqual(result.returncode, 2)
        self.assertIn("F821", result.stderr)

    @unittest.skipUnless(shutil.which("ruff"), "ruff가 설치된 환경에서만 확인한다")
    def test_ignores_files_outside_the_project(self) -> None:
        project = self.tmp / "project"
        project.mkdir()
        outside = self.tmp / "scratch.py"
        outside.write_text("print(undefined_name)\n")

        result = run_hook({"tool_input": {"file_path": str(outside)}}, project_dir=project)

        self.assertEqual(result.returncode, 0)
        self.assertEqual(outside.read_text(), "print(undefined_name)\n")

    @unittest.skipUnless(shutil.which("ruff"), "ruff가 설치된 환경에서만 확인한다")
    def test_caps_the_error_output(self) -> None:
        target = self.tmp / "many.py"
        target.write_text("".join(f"print(name_{i})\n" for i in range(200)))

        result = run_hook({"tool_input": {"file_path": str(target)}}, project_dir=self.tmp)

        self.assertEqual(result.returncode, 2)
        self.assertLessEqual(len(result.stderr.splitlines()), 25)
        self.assertIn("더 있다", result.stderr)


if __name__ == "__main__":
    unittest.main()
