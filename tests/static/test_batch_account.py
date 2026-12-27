"""배치 잡 계정 batch의 선언 검증(BATCH-R18).

실제 접속은 tests/cluster/test_batch_account.py가 본다.
계정은 카탈로그(Polaris)와 오브젝트 스토리지(SeaweedFS S3)에 하나씩 있고,
둘 다 호스트의 Spark만 쓴다.
"""

import json
import os
import re
import subprocess
from pathlib import Path
from typing import Any

import yaml

from scripts import s3_config
from tests.static.manifests import ROOT

# 메인 레포 변경 016 설계의 권한 일곱. 테이블의 읽기·쓰기·속성 변경과 목록만 된다.
BATCH_PRIVILEGES = {
    "TABLE_LIST",
    "TABLE_READ_PROPERTIES",
    "TABLE_WRITE_PROPERTIES",
    "TABLE_READ_DATA",
    "TABLE_WRITE_DATA",
    "NAMESPACE_LIST",
    "NAMESPACE_READ_PROPERTIES",
}
# 테이블이나 네임스페이스를 만들거나 지우는 권한과, 그것을 포함하는 묶음 권한.
CREATE_OR_DROP = {
    "CATALOG_MANAGE_CONTENT",
    "CATALOG_MANAGE_METADATA",
    "CATALOG_MANAGE_ACCESS",
    "TABLE_CREATE",
    "TABLE_DROP",
    "TABLE_FULL_METADATA",
    "NAMESPACE_CREATE",
    "NAMESPACE_DROP",
    "NAMESPACE_FULL_METADATA",
}
BATCH_S3_ACTIONS = ("Read:lakehouse", "Write:lakehouse", "List:lakehouse")
# up.sh가 .env.local에 쓰는 항목과 읽는 Secret. 이름은 batch 레포의 .env.example과 같다.
CONNECTION_ENTRIES = {
    "CATALOG_BATCH_CLIENT_ID": "catalog polaris-principal-batch client-id",
    "CATALOG_BATCH_CLIENT_SECRET": "catalog polaris-principal-batch client-secret",
    "S3_BATCH_ACCESS_KEY": "storage seaweedfs-s3-config batch-access-key",
    "S3_BATCH_SECRET_KEY": "storage seaweedfs-s3-config batch-secret-key",
}

FAKE_KUBECTL = """#!/bin/sh
# 가짜 kubectl. `get secret <이름>`은 MISSING에 없는 이름만 있다고 답하고,
# `--output jsonpath={.data.<키>}`는 EMPTY_KEYS에 있는 키만 비워 답한다.
# 나머지 호출은 인자를 기록하고 성공한다.
echo "$*" >> "$CALLS"
if [ "$1" = "--namespace" ] && [ "$3" = "get" ]; then
  name="$5"
  for missing in $MISSING; do
    if [ "$2/$name" = "$missing" ]; then exit 1; fi
  done
  if [ "$6" = "--output" ]; then
    for key in $EMPTY_KEYS; do
      if [ "$7" = "jsonpath={.data.$key}" ]; then exit 0; fi
    done
    printf 'c2VjcmV0'
  fi
  exit 0
fi
exit 0
"""


def batch_principal() -> dict[str, Any]:
    path = ROOT / "environments/local/catalog-setup.values.yaml"
    values = yaml.safe_load(path.read_text(encoding="utf-8"))
    found = [entry for entry in values["principals"] if entry["name"] == "batch"]
    assert len(found) == 1, "카탈로그 계정 batch가 하나 있어야 한다"
    return dict(found[0])


def run_secrets(tmp_path: Path, missing: str, empty_keys: str = "") -> tuple[int, str, list[str]]:
    """레포의 secrets.sh를 가짜 kubectl로 돌려 종료 코드, 로그, Secret 생성 호출을 돌려준다."""
    kubectl = tmp_path / "kubectl"
    kubectl.write_text(FAKE_KUBECTL, encoding="utf-8")
    kubectl.chmod(0o755)
    calls = tmp_path / "calls"
    done = subprocess.run(  # noqa: S603  # 레포의 스크립트를 가짜 kubectl로 돌린다
        ["bash", str(ROOT / "scripts/secrets.sh")],  # noqa: S607
        env={
            **os.environ,
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
            "CALLS": str(calls),
            "MISSING": missing,
            "EMPTY_KEYS": empty_keys,
        },
        capture_output=True,
        text=True,
        check=False,
    )
    created = [c for c in calls.read_text(encoding="utf-8").splitlines() if "create secret" in c]
    return done.returncode, done.stderr, created


def test_batch_r18_catalog_account_maintains_tables_but_cannot_create_or_drop() -> None:
    """[BATCH-R18] 카탈로그 계정 batch는 테이블 읽기·쓰기·속성 변경만 하고 만들거나 지우지 못한다.

    권한 일곱은 메인 레포 변경 016의 설계와 같다.
    """
    principal = batch_principal()

    assert principal["role"] == "batch_maintainer"
    assert set(principal["privileges"]) == BATCH_PRIVILEGES
    assert not set(principal["privileges"]) & CREATE_OR_DROP


def test_batch_r18_s3_account_reaches_only_the_lakehouse_bucket() -> None:
    """[BATCH-R18] S3 계정 batch는 lakehouse의 읽기·쓰기·목록만 되고 다른 버킷에 닿지 못한다.

    SeaweedFS에서 객체 삭제는 Write 동작에 든다. 스냅숏 만료가 파일을 지운다.
    """
    identities = {i.name: i for i in s3_config.load(ROOT / "platform/seaweedfs/identities.json")}

    batch = identities["batch"]

    assert sorted(batch.actions) == sorted(BATCH_S3_ACTIONS)
    # 호스트의 Spark만 쓴다. 클러스터 안의 어느 네임스페이스에도 키를 나눠 주지 않는다.
    assert batch.namespaces == ()


def test_batch_r18_secrets_creates_the_catalog_account_on_a_new_cluster(tmp_path: Path) -> None:
    """[BATCH-R18] 새 클러스터에서 카탈로그 계정 batch의 자격 증명 Secret을 만든다."""
    code, log, created = run_secrets(
        tmp_path, "catalog/polaris-root catalog/polaris-principal-batch"
    )

    assert code == 0, log
    batch = [c for c in created if "polaris-principal-batch" in c]
    assert len(batch) == 1, created
    assert batch[0].startswith("create secret generic polaris-principal-batch --namespace catalog")
    assert "--from-file=client-id=" in batch[0]
    assert "--from-file=client-secret=" in batch[0]


def test_batch_r18_secrets_adds_the_catalog_account_to_a_running_cluster(tmp_path: Path) -> None:
    """[BATCH-R18] 다른 계정이 이미 있는 클러스터에서도 없는 카탈로그 계정의 Secret만 만든다.

    계정 batch를 더한 뒤 떠 있는 클러스터에서 up.sh를 다시 실행한 경우다. 초기 설정 Job은 값이
    바뀌어 다시 돌고 이 Secret을 마운트한다. 없으면 Job이 뜨지 못한다.
    """
    code, log, created = run_secrets(tmp_path, "catalog/polaris-principal-batch")

    assert code == 0, log
    assert len(created) == 1, created
    assert created[0].startswith(
        "create secret generic polaris-principal-batch --namespace catalog"
    )


def test_batch_r18_secrets_warns_when_running_storage_lacks_a_declared_identity(
    tmp_path: Path,
) -> None:
    """[BATCH-R18] 떠 있는 S3 설정에 선언한 신원의 키가 없으면 다시 만드는 방법을 알린다.

    S3 설정 Secret은 신원 전체를 한 문서로 담고, 스크립트는 Secret을 새로 만들기만 한다(INFRA-R10).
    떠 있는 클러스터에 신원을 더하지 못하므로 조용히 넘어가지 않고 알린다.
    """
    code, log, created = run_secrets(tmp_path, "", empty_keys="batch-access-key")

    assert code == 0, log
    assert created == []
    assert re.search(r"seaweedfs-s3-config.*batch", log), log
    assert "down.sh" in log


def test_batch_r18_up_writes_the_batch_connection_entries() -> None:
    """[BATCH-R18] up.sh는 batch 계정의 접속 정보 넷을 Secret에서 읽어 .env.local에 쓴다."""
    script = (ROOT / "scripts/up.sh").read_text(encoding="utf-8")

    for name, source in CONNECTION_ENTRIES.items():
        assert f'echo "{name}=$(read_secret {source})"' in script, name


def test_batch_r18_env_example_lists_the_batch_entries_without_values() -> None:
    """[BATCH-R18] .env.example에 batch 계정의 항목 이름만 있고 값은 비어 있다."""
    lines = (ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
    entries = dict(line.split("=", 1) for line in lines if line and not line.startswith("#"))

    for name in CONNECTION_ENTRIES:
        assert entries.get(name) == "", name


def test_batch_r18_catalog_setup_mounts_the_batch_secret() -> None:
    """[BATCH-R18] 초기 설정 Job이 batch 계정의 Secret을 마운트해 그 값으로 자격 증명을 맞춘다."""
    rendered = subprocess.run(  # noqa: S603  # 레포의 차트를 로컬 값으로 렌더링한다
        [  # noqa: S607
            "helm",
            "template",
            "catalog-setup",
            str(ROOT / "charts/catalog-setup"),
            "--values",
            str(ROOT / "environments/local/catalog-setup.values.yaml"),
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    job = next(
        doc
        for doc in yaml.safe_load_all(rendered)
        if isinstance(doc, dict) and doc["kind"] == "Job"
    )
    spec = job["spec"]["template"]["spec"]
    volumes = {v["name"]: v for v in spec["volumes"]}
    mounts = {m["name"]: m["mountPath"] for m in spec["containers"][0]["volumeMounts"]}
    principals = json.loads(
        next(e["value"] for e in spec["containers"][0]["env"] if e["name"] == "PRINCIPALS")
    )

    assert volumes["principal-batch"]["secret"]["secretName"] == "polaris-principal-batch"
    assert mounts["principal-batch"] == "/etc/principals/batch"
    assert "batch" in {p["name"] for p in principals}
