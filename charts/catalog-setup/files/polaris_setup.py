"""Polaris에 카탈로그, 계정, 역할, 권한을 만든다. 다시 실행해도 결과가 같다.

클러스터 안의 Job이 실행한다. 표준 라이브러리만 쓴다.
접속 정보와 자격 증명은 환경변수와 마운트한 Secret 파일에서 읽고 화면에 내지 않는다.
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
from typing import Any

CONFLICT = 409
WAIT_SECONDS = 300


@dataclass(frozen=True, slots=True)
class Catalog:
    name: str
    base_location: str
    s3_endpoint: str
    region: str


@dataclass(frozen=True, slots=True)
class Principal:
    name: str
    role: str
    privileges: tuple[str, ...]
    client_id: str
    client_secret: str


@dataclass(frozen=True, slots=True)
class Step:
    method: str
    path: str
    body: dict[str, Any]
    # 만드는 요청은 "이미 있음"(409)을 성공으로 친다.
    conflict_ok: bool = False


def plan(catalog: Catalog, principals: list[Principal]) -> list[Step]:
    """관리 API에 보낼 요청을 순서대로 만든다. 입출력은 하지 않는다."""
    storage = {
        "storageType": "S3",
        "allowedLocations": [catalog.base_location],
        # Polaris만 쓰는 주소다. `endpoint`로 주면 클라이언트에게 내려가 그쪽 설정을 덮어쓰고,
        # 클러스터 안의 주소는 호스트에서 풀리지 않는다. 엔진은 자기 주소를 직접 쓴다.
        "endpointInternal": catalog.s3_endpoint,
        "pathStyleAccess": True,
        # 오브젝트 스토리지에 STS가 없다. 엔진은 자기 S3 키를 직접 쓴다.
        "stsUnavailable": True,
        "region": catalog.region,
    }
    created = {
        "name": catalog.name,
        "type": "INTERNAL",
        "properties": {"default-base-location": catalog.base_location},
        "storageConfigInfo": storage,
    }
    steps = [Step("POST", "/catalogs", {"catalog": created}, conflict_ok=True)]
    for principal in principals:
        name, role = principal.name, principal.role
        role_body = {"principalRole": {"name": role}}
        # 카탈로그 역할은 계정 역할과 같은 이름으로 하나씩 둔다.
        catalog_role = {"catalogRole": {"name": role}}
        credentials = {"clientId": principal.client_id, "clientSecret": principal.client_secret}
        steps += [
            Step("POST", "/principals", {"principal": {"name": name}}, conflict_ok=True),
            # 서버가 만든 값 대신 미리 만들어 둔 Secret의 값으로 맞춘다.
            Step("POST", f"/principals/{name}/reset", credentials),
            Step("POST", "/principal-roles", role_body, conflict_ok=True),
            Step("PUT", f"/principals/{name}/principal-roles", role_body),
            Step("POST", f"/catalogs/{catalog.name}/catalog-roles", catalog_role, conflict_ok=True),
            Step("PUT", f"/principal-roles/{role}/catalog-roles/{catalog.name}", catalog_role),
        ]
        steps += [
            Step(
                "PUT",
                f"/catalogs/{catalog.name}/catalog-roles/{role}/grants",
                {"grant": {"type": "catalog", "privilege": privilege}},
            )
            for privilege in principal.privileges
        ]
    return steps


class Polaris:
    def __init__(self, url: str, realm: str, ca_file: str) -> None:
        self._url = url.rstrip("/")
        self._headers = {"Polaris-Realm": realm}
        self._context = ssl.create_default_context(cafile=ca_file)

    def _open(self, request: urllib.request.Request) -> Any:
        with urllib.request.urlopen(request, context=self._context, timeout=30) as response:  # noqa: S310
            payload = response.read()
        return json.loads(payload) if payload else None

    def login(self, client_id: str, client_secret: str) -> None:
        basic = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode()
        form = {"grant_type": "client_credentials", "scope": "PRINCIPAL_ROLE:ALL"}
        request = urllib.request.Request(  # noqa: S310  # 주소는 values로 준 Polaris 서비스다
            f"{self._url}/api/catalog/v1/oauth/tokens",
            data=urllib.parse.urlencode(form).encode(),
            headers={**self._headers, "Authorization": f"Basic {basic}"},
            method="POST",
        )
        token = self._open(request)["access_token"]
        self._headers = {
            **self._headers,
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }

    def apply(self, step: Step) -> str:
        request = urllib.request.Request(  # noqa: S310
            f"{self._url}/api/management/v1{step.path}",
            data=json.dumps(step.body).encode(),
            headers=self._headers,
            method=step.method,
        )
        try:
            self._open(request)
        except urllib.error.HTTPError as error:
            if error.code == CONFLICT and step.conflict_ok:
                return "이미 있다"
            raise
        return "적용"


def read(path: Path) -> str:
    return path.read_text(encoding="utf-8").strip()


def main() -> int:
    env = os.environ
    catalog = Catalog(
        env["CATALOG_NAME"],
        env["CATALOG_BASE_LOCATION"],
        env["CATALOG_S3_ENDPOINT"],
        env["CATALOG_REGION"],
    )
    principals = [
        Principal(
            entry["name"],
            entry["role"],
            tuple(entry["privileges"]),
            read(Path("/etc/principals") / entry["name"] / "client-id"),
            read(Path("/etc/principals") / entry["name"] / "client-secret"),
        )
        for entry in json.loads(env["PRINCIPALS"])
    ]
    polaris = Polaris(env["POLARIS_URL"], env["POLARIS_REALM"], env["POLARIS_CA_FILE"])
    deadline = time.monotonic() + WAIT_SECONDS
    while True:
        try:
            polaris.login(read(Path("/etc/root/client-id")), read(Path("/etc/root/client-secret")))
            break
        except (urllib.error.URLError, OSError) as error:
            # Polaris가 막 뜨는 중일 수 있다. 제한 시간까지 다시 시도한다.
            if time.monotonic() >= deadline:
                print(f"[setup] Polaris에 로그인하지 못했다: {error}", file=sys.stderr)
                return 1
            time.sleep(5)
    for step in plan(catalog, principals):
        try:
            outcome = polaris.apply(step)
        except urllib.error.HTTPError as error:
            detail = error.read().decode(errors="replace")[:500]
            print(f"[setup] 실패 {step.method} {step.path}: {error.code} {detail}", file=sys.stderr)
            return 1
        print(f"[setup] {step.method} {step.path}: {outcome}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
