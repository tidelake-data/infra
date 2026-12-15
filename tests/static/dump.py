"""렌더링한 선언 전체를 표준 출력으로 내보낸다. CI의 스키마 검사(kubeconform)가 읽는다.

uv run python -m tests.static.dump
"""

import sys

import yaml

from tests.static import manifests


def main() -> int:
    yaml.safe_dump_all(manifests.rendered(), sys.stdout, sort_keys=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
