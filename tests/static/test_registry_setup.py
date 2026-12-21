"""이미지 저장소 초기 설정이 만드는 프로젝트와 계정의 검증(INFRA-R22). Harbor에 붙지 않는다."""

import importlib.util
from types import ModuleType
from typing import Any

import pytest
import yaml

from tests.static.manifests import ROOT

SCRIPT = ROOT / "charts/registry-setup/files/harbor_setup.py"


def load_script() -> ModuleType:
    spec = importlib.util.spec_from_file_location("harbor_setup", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def local_values() -> dict[str, Any]:
    path = ROOT / "environments/local/registry-setup.values.yaml"
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(loaded, dict)
    return loaded


class FakeHarbor:
    """Harbor의 관리 API를 흉내 낸다. 받은 요청을 순서대로 적어 둔다."""

    def __init__(self) -> None:
        self.projects: dict[str, int] = {}
        self.robots: dict[int, dict[str, Any]] = {}
        self.secrets: dict[int, str] = {}
        self.calls: list[str] = []

    def ensure_project(self, name: str) -> int:
        self.calls.append(f"project {name}")
        return self.projects.setdefault(name, len(self.projects) + 1)

    def project_robots(self, project_id: int) -> list[dict[str, Any]]:
        assert project_id in self.projects.values()
        return [{"id": key, **robot} for key, robot in self.robots.items()]

    def create_robot(self, body: dict[str, Any]) -> dict[str, Any]:
        key = len(self.robots) + 1
        namespace = body["permissions"][0]["namespace"]
        created = {**body, "name": f"robot${namespace}+{body['name']}"}
        self.robots[key] = created
        self.calls.append(f"create {created['name']}")
        return {"id": key, **created}

    def update_robot(self, robot_id: int, body: dict[str, Any]) -> None:
        self.robots[robot_id] = {key: value for key, value in body.items() if key != "id"}
        self.calls.append(f"update {body['name']}")

    def set_secret(self, robot_id: int, secret: str) -> None:
        self.secrets[robot_id] = secret
        self.calls.append(f"secret {self.robots[robot_id]['name']}")


def actions(robot: dict[str, Any]) -> set[str]:
    return {
        f"{access['resource']}:{access['action']}"
        for permission in robot["permissions"]
        for access in permission["access"]
    }


def test_infra_r22_setup_creates_a_private_project_and_each_robot_with_its_secret() -> None:
    """[INFRA-R22] 비공개 프로젝트를 만들고, 계정마다 정해 둔 권한과 비밀값을 넣는다."""
    setup = load_script()
    harbor = FakeHarbor()
    robots = [
        setup.Robot("push", ("push", "pull"), "robot$tidelake+push", "Aa1push"),
        setup.Robot("pull", ("pull",), "robot$tidelake+pull", "Aa1pull"),
    ]

    setup.reconcile(harbor, "tidelake", robots)

    assert harbor.calls == [
        "project tidelake",
        "create robot$tidelake+push",
        "secret robot$tidelake+push",
        "create robot$tidelake+pull",
        "secret robot$tidelake+pull",
    ]
    assert setup.project_body("tidelake")["metadata"] == {"public": "false"}
    assert harbor.secrets == {1: "Aa1push", 2: "Aa1pull"}
    assert actions(harbor.robots[1]) == {"repository:push", "repository:pull"}
    assert actions(harbor.robots[2]) == {"repository:pull"}
    for robot in harbor.robots.values():
        assert robot["level"] == "project"
        assert [p["namespace"] for p in robot["permissions"]] == ["tidelake"]


def test_infra_r22_running_setup_again_updates_instead_of_duplicating() -> None:
    """[INFRA-R22] 다시 실행하면 계정을 새로 만들지 않고 권한과 비밀값을 선언대로 되돌린다."""
    setup = load_script()
    harbor = FakeHarbor()
    name = "robot$tidelake+pull"
    setup.reconcile(harbor, "tidelake", [setup.Robot("pull", ("pull", "push"), name, "old")])
    harbor.calls.clear()

    setup.reconcile(harbor, "tidelake", [setup.Robot("pull", ("pull",), name, "new")])

    assert harbor.calls == ["project tidelake", f"update {name}", f"secret {name}"]
    assert len(harbor.robots) == 1
    assert actions(harbor.robots[1]) == {"repository:pull"}
    assert harbor.secrets == {1: "new"}


def test_infra_r22_setup_fails_when_the_account_name_differs_from_the_secret() -> None:
    """[INFRA-R22] 만들어진 계정 이름이 Secret에 적어 둔 이름과 다르면 실패한다."""
    setup = load_script()
    harbor = FakeHarbor()
    robot = setup.Robot("push", ("push", "pull"), "robot-tidelake-push", "secret")

    with pytest.raises(setup.SetupError, match=r"robot\$tidelake\+push"):
        setup.reconcile(harbor, "tidelake", [robot])


def test_infra_r22_local_accounts_are_split_by_purpose() -> None:
    """[INFRA-R22] 올리는 계정은 올리기와 받기, 받는 계정은 받기만 선언한다."""
    declared = {entry["name"]: set(entry["actions"]) for entry in local_values()["robots"]}

    assert declared == {"push": {"push", "pull"}, "pull": {"pull"}}
