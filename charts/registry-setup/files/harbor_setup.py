"""Harbor에 비공개 프로젝트와 용도별 로봇 계정을 만든다. 다시 실행해도 결과가 같다.

클러스터 안의 Job이 실행한다. 표준 라이브러리만 쓴다.
접속 정보와 비밀값은 환경변수와 마운트한 Secret 파일에서 읽고 화면에 내지 않는다.
"""

import base64
import json
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

ADMIN = "admin"
CONFLICT = 409
WAIT_SECONDS = 300
# 만료 없음. 클러스터를 새로 만들면 계정도 새로 만들어진다.
NEVER_EXPIRES = -1


class SetupError(Exception):
    """초기 설정을 끝낼 수 없다."""


@dataclass(frozen=True, slots=True)
class Robot:
    name: str
    actions: tuple[str, ...]
    # scripts/secrets.sh가 Secret에 적어 둔 로그인 이름. Harbor가 만든 이름과 같아야 한다.
    login: str
    secret: str


class Registry(Protocol):
    def ensure_project(self, name: str) -> int: ...
    def project_robots(self, project_id: int) -> list[dict[str, Any]]: ...
    def create_robot(self, body: dict[str, Any]) -> dict[str, Any]: ...
    def update_robot(self, robot_id: int, body: dict[str, Any]) -> None: ...
    def set_secret(self, robot_id: int, secret: str) -> None: ...


def project_body(name: str) -> dict[str, Any]:
    # 비공개 프로젝트는 인증 없이 받을 수 없다(INFRA-R21).
    return {"project_name": name, "metadata": {"public": "false"}}


def permissions(project: str, robot: Robot) -> list[dict[str, Any]]:
    access = [{"resource": "repository", "action": action} for action in robot.actions]
    return [{"kind": "project", "namespace": project, "access": access}]


def robot_body(project: str, robot: Robot) -> dict[str, Any]:
    return {
        "name": robot.name,
        "level": "project",
        "duration": NEVER_EXPIRES,
        "description": "infra의 charts/registry-setup이 관리한다",
        "permissions": permissions(project, robot),
    }


def reconcile(registry: Registry, project: str, robots: list[Robot]) -> None:
    """프로젝트와 계정을 선언대로 맞춘다. 입출력은 registry에 맡긴다."""
    project_id = registry.ensure_project(project)
    existing = {found["name"]: found for found in registry.project_robots(project_id)}
    for robot in robots:
        # Harbor는 계정 이름 앞에 머리말과 프로젝트 이름을 붙인다(robot$<프로젝트>+<이름>).
        found = next(
            (item for name, item in existing.items() if name.endswith(f"{project}+{robot.name}")),
            None,
        )
        if found is None:
            found = registry.create_robot(robot_body(project, robot))
        else:
            registry.update_robot(
                found["id"], {**found, "permissions": permissions(project, robot)}
            )
        if found["name"] != robot.login:
            raise SetupError(
                f"계정 이름이 Secret과 다르다: Harbor {found['name']}, Secret {robot.login}"
            )
        # Harbor가 만든 값 대신 미리 만들어 둔 Secret의 값으로 맞춘다.
        registry.set_secret(found["id"], robot.secret)


class Harbor:
    def __init__(self, url: str, ca_file: str, password: str) -> None:
        self._url = f"{url.rstrip('/')}/api/v2.0"
        basic = base64.b64encode(f"{ADMIN}:{password}".encode()).decode()
        self._headers = {"Authorization": f"Basic {basic}", "Content-Type": "application/json"}
        self._context = ssl.create_default_context(cafile=ca_file)

    def _call(self, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
        request = urllib.request.Request(  # noqa: S310  # 주소는 values로 준 Harbor 서비스다
            f"{self._url}{path}",
            data=None if body is None else json.dumps(body).encode(),
            headers=self._headers,
            method=method,
        )
        with urllib.request.urlopen(request, context=self._context, timeout=30) as response:  # noqa: S310
            payload = response.read()
        return json.loads(payload) if payload else None

    def ping(self) -> None:
        self._call("GET", "/users/current")

    def ensure_project(self, name: str) -> int:
        try:
            self._call("POST", "/projects", project_body(name))
        except urllib.error.HTTPError as error:
            if error.code != CONFLICT:
                raise
        return int(self._call("GET", f"/projects/{urllib.parse.quote(name)}")["project_id"])

    def project_robots(self, project_id: int) -> list[dict[str, Any]]:
        query = urllib.parse.urlencode(
            {"q": f"Level=project,ProjectID={project_id}", "page_size": 100}
        )
        found: list[dict[str, Any]] = self._call("GET", f"/robots?{query}") or []
        return found

    def create_robot(self, body: dict[str, Any]) -> dict[str, Any]:
        created: dict[str, Any] = self._call("POST", "/robots", body)
        return created

    def update_robot(self, robot_id: int, body: dict[str, Any]) -> None:
        self._call("PUT", f"/robots/{robot_id}", body)

    def set_secret(self, robot_id: int, secret: str) -> None:
        self._call("PATCH", f"/robots/{robot_id}", {"secret": secret})


def read(path: Path) -> str:
    return path.read_text(encoding="utf-8").strip()


def main() -> int:
    env = os.environ
    robots = [
        Robot(
            entry["name"],
            tuple(entry["actions"]),
            read(Path("/etc/robots") / entry["name"] / "username"),
            read(Path("/etc/robots") / entry["name"] / "secret"),
        )
        for entry in json.loads(env["ROBOTS"])
    ]
    harbor = Harbor(env["HARBOR_URL"], env["HARBOR_CA_FILE"], read(Path(env["HARBOR_ADMIN_FILE"])))
    deadline = time.monotonic() + WAIT_SECONDS
    while True:
        try:
            harbor.ping()
            break
        except (urllib.error.URLError, OSError) as error:
            # Harbor가 막 뜨는 중일 수 있다. 제한 시간까지 다시 시도한다.
            if time.monotonic() >= deadline:
                print(f"[setup] Harbor에 로그인하지 못했다: {error}", file=sys.stderr)
                return 1
            time.sleep(5)
    try:
        reconcile(harbor, env["HARBOR_PROJECT"], robots)
    except urllib.error.HTTPError as error:
        detail = error.read().decode(errors="replace")[:500]
        print(f"[setup] 실패 {error.url}: {error.code} {detail}", file=sys.stderr)
        return 1
    except SetupError as error:
        print(f"[setup] 실패: {error}", file=sys.stderr)
        return 1
    print(f"[setup] 프로젝트 {env['HARBOR_PROJECT']}와 계정 {len(robots)}개를 맞췄다")
    return 0


if __name__ == "__main__":
    sys.exit(main())
