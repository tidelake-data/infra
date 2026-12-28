"""상품 정보를 붙인 카테고리 지표(메인 레포 변경 014)의 infra 몫 검증(ENRICHOPS-R4).

결합과 집계는 gold-behavior 안에서 돈다. 새 잡과 새 컨테이너가 없고, gold가 시작할 때
cdc-tables가 만든 bronze.cdc_products, bronze.cdc_orders를 읽으므로 cdc-tables 뒤에 뜬다.
"""

import os
import subprocess
import tomllib
from pathlib import Path
from typing import Any

import yaml

from tests.static import manifests
from tests.static.manifests import ROOT

# 한도는 INFRA-R8의 것을 그대로 쓴다. 따로 적으면 한쪽만 바뀐다.
from tests.static.test_declarations import CPU_BUDGET_MILLIS, MEMORY_BUDGET_BYTES

JOB_ORDER = ["bronze-behavior", "silver-behavior", "cdc-tables", "gold-behavior"]
GOLD = "gold-behavior"
ENRICH_TABLE = "gold.category_activity_1m"
SYNC_WAVE = "argocd.argoproj.io/sync-wave"
# 카탈로그 계정이 bronze 테이블을 읽는 데 필요한 권한. CATALOG_MANAGE_CONTENT는 이 전부를 포함한다.
TABLE_READ = {"TABLE_LIST", "TABLE_READ_PROPERTIES", "TABLE_READ_DATA", "NAMESPACE_LIST"}
CATALOG_MANAGE_CONTENT = "CATALOG_MANAGE_CONTENT"

Doc = dict[str, Any]


def contracts_lock() -> dict[str, str]:
    lock: dict[str, str] = tomllib.loads((ROOT / "contracts.lock").read_text(encoding="utf-8"))
    return lock


def pinned_file(path: str) -> str:
    """고정한 contracts 커밋의 파일 내용."""
    contracts = Path(os.environ.get("CONTRACTS_DIR", ROOT.parent / "contracts"))
    shown = subprocess.run(  # noqa: S603  # 고정된 git 명령이고 커밋 값은 레포의 잠금 파일에서 온다
        ["git", "-C", str(contracts), "show", f"{contracts_lock()['commit']}:{path}"],  # noqa: S607
        capture_output=True,
        text=True,
        check=True,
    )
    return shown.stdout


def job_waves() -> dict[str, int]:
    return {
        app["metadata"]["name"]: int(app["metadata"]["annotations"][SYNC_WAVE])
        for app in manifests.applications()
        if app["metadata"]["name"] in JOB_ORDER
    }


def gold_deployment() -> Doc:
    for doc in manifests.rendered():
        if doc.get("kind") == "FlinkDeployment" and doc["metadata"]["name"] == GOLD:
            found: Doc = doc
            return found
    raise AssertionError(f"{GOLD} FlinkDeployment가 없다")


def gold_env() -> dict[str, Doc]:
    pod = gold_deployment()["spec"]["podTemplate"]["spec"]
    main = next(c for c in pod["containers"] if c["name"] == "flink-main-container")
    return {item["name"]: item for item in main.get("env", [])}


def gold_waited() -> set[str]:
    pod = gold_deployment()["spec"]["podTemplate"]["spec"]
    init = next(c for c in pod.get("initContainers", []) if c["name"] == "wait-dependencies")
    return {str(arg).partition("=")[2] for arg in init.get("args", [])}


def test_enrichops_r4_jobs_start_bronze_silver_cdc_tables_then_gold() -> None:
    """[ENRICHOPS-R4] 잡은 bronze, silver, cdc-tables, gold 순서로 하나씩 반영된다.

    gold가 bronze.cdc_*를 읽는다. 없으면 잡이 실패하고 다시 떠서 잡 파일을 한 번 더 올린다.
    """
    waves = job_waves()

    assert sorted(waves, key=waves.__getitem__) == JOB_ORDER
    assert len(set(waves.values())) == len(JOB_ORDER), waves


def test_enrichops_r4_streaming_jobs_stay_four_within_the_local_budget() -> None:
    """[ENRICHOPS-R4] FlinkDeployment는 넷 그대로이고 상한 합이 22.5GiB·12코어 이하다."""
    docs = manifests.rendered()
    jobs = {d["metadata"]["name"] for d in docs if d.get("kind") == "FlinkDeployment"}
    running = [c for c in manifests.containers(docs) if c.long_running]

    memory = sum((c.memory_limit_bytes or 0) * c.replicas for c in running)
    cpu = sum((c.cpu_limit_millis or 0) * c.replicas for c in running)

    assert jobs == set(JOB_ORDER)
    assert memory <= MEMORY_BUDGET_BYTES, f"메모리 상한 합 {memory / 2**30:.2f}GiB"
    assert cpu <= CPU_BUDGET_MILLIS, f"CPU 상한 합 {cpu / 1000:.2f}코어"


def test_enrichops_r4_pinned_contract_defines_the_category_table() -> None:
    """[ENRICHOPS-R4] 고정한 contracts 커밋이 0.7.0이고 gold.category_activity_1m을 정의한다.

    잡이 이 계약으로 Iceberg와 ClickHouse에 테이블을 만든다. infra가 만들 DDL은 없다.
    """
    lock = contracts_lock()
    tables = tomllib.loads(pinned_file("tables.toml"))["tables"]

    assert lock["version"] == "0.7.0"
    assert pinned_file("VERSION").strip() == lock["version"]
    assert tables[ENRICH_TABLE]["version"] == "emitted_at"


def test_enrichops_r4_gold_waits_for_the_catalog_holding_bronze_tables() -> None:
    """[ENRICHOPS-R4] gold는 bronze.cdc_*가 있는 카탈로그를 기다린 뒤 시작한다.

    bronze는 Kafka가 아니라 카탈로그에서 읽으므로 Kafka는 기다리지 않는다.
    """
    env = gold_env()
    catalog = env["CATALOG_URI"]["value"].split("/")[2]

    assert catalog in gold_waited()
    assert "KAFKA_BOOTSTRAP_SERVERS" not in env


def test_enrichops_r4_gold_catalog_account_reads_bronze_tables() -> None:
    """[ENRICHOPS-R4] gold-behavior의 카탈로그 계정은 bronze.cdc_*를 읽을 수 있다."""
    secret = gold_env()["CATALOG_CLIENT_ID"]["valueFrom"]["secretKeyRef"]["name"]
    values = yaml.safe_load((ROOT / "environments/local/catalog-setup.values.yaml").read_text())
    principals = {p["name"]: set(p["privileges"]) for p in values["principals"]}

    granted = principals[str(secret).removeprefix("polaris-principal-")]

    assert CATALOG_MANAGE_CONTENT in granted or granted >= TABLE_READ, granted


def test_enrichops_r4_clickhouse_account_of_gold_covers_every_gold_table() -> None:
    """[ENRICHOPS-R4] gold가 쓰는 ClickHouse 계정은 gold.*에 테이블을 만들고 쓴다(새 것 포함)."""
    user = gold_env()["CLICKHOUSE_USER"]["value"]
    installation = next(
        d for d in manifests.rendered() if d.get("kind") == "ClickHouseInstallation"
    )
    users = installation["spec"]["configuration"]["users"]

    assert "GRANT SELECT, INSERT, CREATE TABLE ON gold.*" in users[f"{user}/grants/query"]
