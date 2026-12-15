"""guard-secrets hook은 자기 오류로 검사를 못 하면 통과시키지 않고 막는다."""

import json
import subprocess
import sys
import unittest
from pathlib import Path

HOOK = Path(__file__).resolve().parents[1] / "guard-secrets.py"


def run_hook(payload: object) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603  # 테스트 대상 hook을 현재 인터프리터로 실행한다
        [sys.executable, str(HOOK)],
        input=json.dumps(payload),
        capture_output=True,
        text=True,
        check=False,
    )


class GuardFailClosedTest(unittest.TestCase):
    def test_unexpected_payload_shape_blocks_instead_of_crashing(self) -> None:
        for payload in ({"tool_input": ["ls"]}, ["ls"], {"tool_input": None}):
            with self.subTest(payload=payload):
                result = run_hook(payload)
                self.assertEqual(result.returncode, 2)
                self.assertIn("검사하지 못해", result.stderr)

    def test_ordinary_command_still_passes(self) -> None:
        self.assertEqual(run_hook({"tool_input": {"command": "ls"}}).returncode, 0)


if __name__ == "__main__":
    unittest.main()
