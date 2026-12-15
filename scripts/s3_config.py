"""S3 신원 선언에서 SeaweedFS의 인증 설정과 신원별 접근 키를 만든다(INFRA-R17).

secrets.sh가 부른다. 만든 값은 지정한 디렉터리의 파일로만 쓰고 화면에 내지 않는다.

    python3 scripts/s3_config.py <선언 파일> <출력 디렉터리>

출력 디렉터리에는 seaweedfs_s3_config(설정 전체)와 신원별 <이름>.access-key,
<이름>.secret-key, 그리고 <이름>.namespaces(키를 받을 네임스페이스 목록)가 생긴다.
"""

import json
import secrets
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

ACCESS_KEY_BYTES = 10
SECRET_KEY_BYTES = 24
EXPECTED_ARGS = 3


@dataclass(frozen=True, slots=True)
class Identity:
    name: str
    actions: tuple[str, ...]
    # 이 신원의 키를 Secret으로 받을 네임스페이스. 호스트에서만 쓰면 비운다.
    namespaces: tuple[str, ...]


def load(path: Path) -> list[Identity]:
    entries = json.loads(path.read_text(encoding="utf-8"))
    return [
        Identity(entry["name"], tuple(entry["actions"]), tuple(entry.get("namespaces", ())))
        for entry in entries
    ]


def build(
    identities: list[Identity], make_key: Callable[[int], str]
) -> tuple[dict[str, tuple[str, str]], str]:
    """신원마다 키를 새로 만들고, 그 키와 선언한 동작을 담은 설정 문서를 돌려준다."""
    keys = {
        identity.name: (make_key(ACCESS_KEY_BYTES), make_key(SECRET_KEY_BYTES))
        for identity in identities
    }
    config = {
        "identities": [
            {
                "name": identity.name,
                "credentials": [
                    {"accessKey": keys[identity.name][0], "secretKey": keys[identity.name][1]}
                ],
                "actions": list(identity.actions),
            }
            for identity in identities
        ]
    }
    return keys, json.dumps(config)


def main(argv: list[str]) -> int:
    if len(argv) != EXPECTED_ARGS:
        print("사용법: s3_config.py <선언 파일> <출력 디렉터리>", file=sys.stderr)
        return 2
    identities = load(Path(argv[1]))
    out = Path(argv[2])
    keys, config = build(identities, secrets.token_hex)
    (out / "seaweedfs_s3_config").write_text(config, encoding="utf-8")
    for identity in identities:
        access, secret = keys[identity.name]
        (out / f"{identity.name}.access-key").write_text(access, encoding="utf-8")
        (out / f"{identity.name}.secret-key").write_text(secret, encoding="utf-8")
        (out / f"{identity.name}.namespaces").write_text(
            "\n".join(identity.namespaces), encoding="utf-8"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
