"""카탈로그 초기 설정이 만드는 요청 순서의 검증(INFRA-R15). Polaris에 붙지 않는다."""

import importlib.util
from types import ModuleType
from typing import Any

import yaml

from tests.static.manifests import ROOT

SCRIPT = ROOT / "charts/catalog-setup/files/polaris_setup.py"
READ_ONLY = {
    "TABLE_LIST",
    "TABLE_READ_PROPERTIES",
    "TABLE_READ_DATA",
    "NAMESPACE_LIST",
    "NAMESPACE_READ_PROPERTIES",
}


def load_script() -> ModuleType:
    spec = importlib.util.spec_from_file_location("polaris_setup", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def local_values() -> dict[str, Any]:
    path = ROOT / "environments/local/catalog-setup.values.yaml"
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(loaded, dict)
    return loaded


def test_infra_r15_setup_creates_catalog_then_each_principal_with_given_credentials() -> None:
    """[INFRA-R15] 카탈로그를 만들고, 계정마다 정해 둔 자격 증명과 역할, 권한을 준다."""
    setup = load_script()
    catalog = setup.Catalog("lake", "s3://lake/warehouse", "https://s3.example:8333", "us-east-1")
    principal = setup.Principal("writer", "writer_role", ("CATALOG_MANAGE_CONTENT",), "id1", "s1")

    steps = setup.plan(catalog, [principal])

    calls = [(step.method, step.path) for step in steps]
    assert calls == [
        ("POST", "/catalogs"),
        ("POST", "/principals"),
        ("POST", "/principals/writer/reset"),
        ("POST", "/principal-roles"),
        ("PUT", "/principals/writer/principal-roles"),
        ("POST", "/catalogs/lake/catalog-roles"),
        ("PUT", "/principal-roles/writer_role/catalog-roles/lake"),
        ("PUT", "/catalogs/lake/catalog-roles/writer_role/grants"),
    ]
    storage = steps[0].body["catalog"]["storageConfigInfo"]
    assert storage["allowedLocations"] == ["s3://lake/warehouse"]
    assert storage["pathStyleAccess"] is True
    # 오브젝트 스토리지에 STS가 없어 임시 자격 증명을 내려 주지 않는다.
    assert storage["stsUnavailable"] is True
    assert steps[2].body == {"clientId": "id1", "clientSecret": "s1"}
    assert steps[-1].body == {"grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}}


def test_infra_r15_catalog_keeps_its_storage_address_to_itself() -> None:
    """[INFRA-R15] 카탈로그는 저장소 주소를 자기만 쓰고 클라이언트에게 알려 주지 않는다.

    알려 주면 그 값이 클라이언트의 설정을 덮어쓴다. 클러스터 안의 주소는 호스트에서 풀리지 않아
    호스트의 엔진(e2e의 Spark)이 테이블을 읽지 못한다.
    """
    setup = load_script()
    catalog = setup.Catalog("lake", "s3://lake/warehouse", "https://s3.example:8333", "us-east-1")

    storage = setup.plan(catalog, [])[0].body["catalog"]["storageConfigInfo"]

    assert storage["endpointInternal"] == "https://s3.example:8333"
    assert "endpoint" not in storage


def test_infra_r15_creation_steps_tolerate_existing_objects_but_grants_do_not() -> None:
    """[INFRA-R15] 다시 실행해도 되게, 만드는 요청만 "이미 있음"을 성공으로 친다."""
    setup = load_script()
    catalog = setup.Catalog("lake", "s3://lake/warehouse", "https://s3.example:8333", "us-east-1")
    principal = setup.Principal("reader", "reader_role", ("TABLE_READ_DATA",), "id", "secret")

    steps = setup.plan(catalog, [principal])

    assert {step.path for step in steps if step.conflict_ok} == {
        "/catalogs",
        "/principals",
        "/principal-roles",
        "/catalogs/lake/catalog-roles",
    }


def test_infra_r15_local_principals_have_least_privilege() -> None:
    """[INFRA-R15] 검증용 계정은 읽기 권한만, 스트리밍 계정은 내용 관리 권한만 가진다."""
    declared = local_values()["principals"]
    principals = {entry["name"]: set(entry["privileges"]) for entry in declared}

    assert principals["streaming"] == {"CATALOG_MANAGE_CONTENT"}
    assert principals["e2e"] == READ_ONLY
