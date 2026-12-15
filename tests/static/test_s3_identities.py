"""S3 신원 선언과 그것으로 만드는 설정의 검증(INFRA-R17)."""

import json

import yaml

from scripts import s3_config
from tests.static.manifests import ROOT

IDENTITIES = ROOT / "platform/seaweedfs/identities.json"


def declared_buckets() -> set[str]:
    values = yaml.safe_load((ROOT / "environments/local/seaweedfs.values.yaml").read_text("utf-8"))
    return {bucket["name"] for bucket in values["s3"]["createBuckets"]}


def test_infra_r17_services_are_limited_to_declared_buckets() -> None:
    """[INFRA-R17] 관리자를 뺀 모든 신원은 선언한 버킷에 한정된 동작만 가진다."""
    identities = s3_config.load(IDENTITIES)
    services = [identity for identity in identities if identity.name != "admin"]
    assert {identity.name for identity in services} >= {"polaris", "streaming", "e2e"}

    buckets = declared_buckets()
    for identity in services:
        assert identity.actions, identity.name
        for action in identity.actions:
            operation, _, bucket = action.partition(":")
            assert operation != "Admin", identity.name
            assert bucket in buckets, f"{identity.name}: {action}"


def test_infra_r17_each_identity_gets_its_own_generated_keys() -> None:
    """[INFRA-R17] 신원마다 접근 키를 따로 만들고, 선언한 동작을 그대로 설정에 싣는다."""
    identities = [
        s3_config.Identity("writer", ("Read:data", "Write:data"), ("jobs",)),
        s3_config.Identity("reader", ("Read:data",), ()),
    ]
    made = iter(["k1", "s1", "k2", "s2"])

    keys, config = s3_config.build(identities, lambda _bytes: next(made))

    assert keys == {"writer": ("k1", "s1"), "reader": ("k2", "s2")}
    assert json.loads(config) == {
        "identities": [
            {
                "name": "writer",
                "credentials": [{"accessKey": "k1", "secretKey": "s1"}],
                "actions": ["Read:data", "Write:data"],
            },
            {
                "name": "reader",
                "credentials": [{"accessKey": "k2", "secretKey": "s2"}],
                "actions": ["Read:data"],
            },
        ]
    }


def test_infra_r17_declaration_holds_no_keys() -> None:
    """[INFRA-R17] 선언 파일에는 이름, 동작, 쓰는 네임스페이스만 있고 키는 없다."""
    for entry in json.loads(IDENTITIES.read_text("utf-8")):
        assert set(entry) <= {"name", "actions", "namespaces"}
