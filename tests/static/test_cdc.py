"""변경 데이터 수집 선언의 검증(CDC-R1~R5, R8). 실제 동작은 tests/cluster/test_cdc.py가 본다."""

import os
import subprocess
import tomllib
from pathlib import Path
from typing import Any

import yaml

from tests.static import manifests
from tests.static.manifests import ROOT

Doc = dict[str, Any]

DB_HOST_PORT = 5433
DB_NODE_PORT = 32432
TOPIC = "commerce.cdc.products.v1"
SOURCE = "commerce.public.products"
ROLES = {"loadgen", "debezium", "e2e"}
CONNECT_IMAGE = "localhost:8444/tidelake/connect"
JOB = "silver-products"


def application(name: str) -> Doc:
    found = [app for app in manifests.applications() if app["metadata"]["name"] == name]
    assert found, f"Application {name}이 없다"
    return found[0]


def rendered(name: str) -> list[Doc]:
    return manifests.render_application(application(name))


def named(docs: list[Doc], kind: str, name: str) -> Doc:
    found = [d for d in docs if d.get("kind") == kind and d["metadata"]["name"] == name]
    assert found, f"{kind}/{name}이 없다"
    return found[0]


def database() -> Doc:
    spec: Doc = named(rendered("commerce-db"), "Cluster", "commerce-db")["spec"]
    return spec


def init_sql() -> list[str]:
    statements: list[str] = database()["bootstrap"]["initdb"]["postInitApplicationSQL"]
    return statements


def pinned_source() -> Doc:
    """고정한 contracts 커밋의 원천 테이블 정의."""
    lock = tomllib.loads((ROOT / "contracts.lock").read_text(encoding="utf-8"))
    contracts = Path(os.environ.get("CONTRACTS_DIR", ROOT.parent / "contracts"))
    shown = subprocess.run(  # noqa: S603  # 고정된 git 명령이고 커밋 값은 레포의 잠금 파일에서 온다
        ["git", "-C", str(contracts), "show", f"{lock['commit']}:sources.toml"],  # noqa: S607
        capture_output=True,
        text=True,
        check=True,
    )
    source: Doc = tomllib.loads(shown.stdout)["sources"][SOURCE]
    return source


def connector() -> Doc:
    config: Doc = named(rendered("cdc"), "KafkaConnector", "products")["spec"]["config"]
    return config


def grants(topic: str) -> dict[str, set[str]]:
    found: dict[str, set[str]] = {}
    for doc in rendered("kafka"):
        if doc.get("kind") != "KafkaUser":
            continue
        for acl in doc["spec"]["authorization"]["acls"]:
            if acl["resource"].get("name") == topic:
                found.setdefault(doc["metadata"]["name"], set()).update(acl["operations"])
    return found


def test_cdc_r1_source_database_accepts_only_tls_with_a_local_ca_certificate() -> None:
    """[CDC-R1] 원천 DB는 Argo CD가 반영하고, 로컬 CA의 인증서로 TLS 접속만 받는다."""
    spec = database()
    certificate = named(rendered("pki"), "Certificate", "commerce-db-tls")["spec"]

    assert spec["postgresql"]["pg_hba"] == [
        "hostssl all all all scram-sha-256",
        "hostnossl all all all reject",
    ]
    assert spec["certificates"] == {
        "serverTLSSecret": "commerce-db-tls",
        "serverCASecret": "commerce-db-tls",
    }
    assert certificate["issuerRef"]["name"] == "local-ca"
    assert {"localhost", "commerce-db-rw.commerce.svc"} <= set(certificate["dnsNames"])


def test_cdc_r1_source_database_is_reachable_from_the_host() -> None:
    """[CDC-R1] 원천 DB의 접속점은 호스트의 localhost:5433으로 열린다."""
    service = database()["managed"]["services"]["additional"][0]
    kind = yaml.safe_load((ROOT / "kind/cluster.yaml").read_text(encoding="utf-8"))
    mappings = {
        m["hostPort"]: (m["containerPort"], m["listenAddress"])
        for m in kind["nodes"][0]["extraPortMappings"]
    }

    assert service["selectorType"] == "rw"
    assert service["serviceTemplate"]["spec"]["type"] == "NodePort"
    assert [p["nodePort"] for p in service["serviceTemplate"]["spec"]["ports"]] == [DB_NODE_PORT]
    assert mappings[DB_HOST_PORT] == (DB_NODE_PORT, "127.0.0.1")


def test_cdc_r2_each_role_reads_its_password_from_its_own_secret() -> None:
    """[CDC-R2] 원천 DB의 계정은 용도마다 따로이고, 비밀번호는 계정마다 다른 Secret에서 읽는다."""
    roles = {role["name"]: role for role in database()["managed"]["roles"]}

    assert set(roles) == ROLES
    assert all(role["login"] for role in roles.values())
    assert {name: role["passwordSecret"]["name"] for name, role in roles.items()} == {
        name: f"commerce-db-{name}" for name in ROLES
    }
    assert [name for name, role in roles.items() if role.get("replication")] == ["debezium"]
    assert not any(role.get("superuser") or role.get("createdb") for role in roles.values())


def test_cdc_r2_roles_are_granted_only_what_they_need() -> None:
    """[CDC-R2] loadgen은 products의 읽기와 쓰기, 커넥터와 e2e는 읽기만 받는다."""
    sql = init_sql()
    granted = [statement for statement in sql if statement.startswith("GRANT")]

    assert "GRANT SELECT, INSERT, UPDATE, DELETE ON public.products TO loadgen" in granted
    assert "GRANT SELECT ON public.products TO debezium, e2e" in granted
    assert "GRANT CONNECT ON DATABASE commerce TO loadgen, debezium, e2e" in granted
    assert "GRANT USAGE ON SCHEMA public TO loadgen, debezium, e2e" in granted
    assert len(granted) == 4
    assert not any("ALL" in statement or "CREATE ON" in statement for statement in granted)


def test_cdc_r3_source_table_is_created_as_the_pinned_contract_defines() -> None:
    """[CDC-R3] 원천 테이블의 컬럼, 타입, null 허용, 기본 키가 고정한 contracts의 정의와 같다."""
    source = pinned_source()
    columns = ", ".join(
        f"{c['name']} {c['type']}" + ("" if c["nullable"] else " NOT NULL")
        for c in source["columns"]
    )
    key = ", ".join(source["primary_key"])
    expected = f"CREATE TABLE public.products ({columns}, PRIMARY KEY ({key}))"

    assert expected in init_sql()
    # 삭제 레코드가 지워지기 전의 행 전체를 싣는다(CDC-R6).
    assert "ALTER TABLE public.products REPLICA IDENTITY FULL" in init_sql()
    assert "CREATE PUBLICATION products_cdc FOR TABLE public.products" in init_sql()


def test_cdc_r5_database_starts_with_rows_for_the_first_snapshot() -> None:
    """[CDC-R5] 원천 DB는 상품 100건을 가진 채로 만들어져, 커넥터가 처음 뜰 때 읽을 행이 있다."""
    seeds = [s for s in init_sql() if s.startswith("INSERT INTO public.products")]

    assert len(seeds) == 1
    assert "generate_series(1, 100)" in seeds[0]
    assert "'seed-' || lpad(i::text, 6, '0')" in seeds[0]


def test_cdc_r4_connector_is_declared_and_writes_to_the_contract_topic() -> None:
    """[CDC-R4] 커넥터는 선언으로 배포하고, products의 변경을 계약의 토픽에 쓴다."""
    connect = named(rendered("cdc"), "KafkaConnect", "cdc")
    resource = named(rendered("cdc"), "KafkaConnector", "products")
    config = connector()

    assert connect["metadata"]["annotations"]["strimzi.io/use-connector-resources"] == "true"
    assert resource["metadata"]["labels"]["strimzi.io/cluster"] == "cdc"
    assert resource["spec"]["class"] == "io.debezium.connector.postgresql.PostgresConnector"
    assert resource["spec"]["autoRestart"] == {"enabled": True}
    assert config["table.include.list"] == "public.products"
    assert config["publication.name"] == "products_cdc"
    assert config["publication.autocreate.mode"] == "disabled"
    assert config["transforms.route.replacement"] == TOPIC
    assert config["transforms.key.field"] == pinned_source()["primary_key"][0]
    assert TOPIC in {
        d["spec"].get("topicName", d["metadata"]["name"])
        for d in rendered("kafka")
        if d.get("kind") == "KafkaTopic"
    }


def test_cdc_r4_connector_never_registers_schemas() -> None:
    """[CDC-R4] 커넥터는 스키마를 등록하지 않고 레지스트리의 최신 스키마(계약)로만 쓴다."""
    config = connector()

    assert config["value.converter"] == "io.confluent.connect.avro.AvroConverter"
    assert config["value.converter.auto.register.schemas"] is False
    assert config["value.converter.use.latest.version"] is True
    assert config["value.converter.schema.registry.url"].startswith("https://")
    assert config["transforms.name.schema.name"] == "etl.commerce.cdc.v1.ProductChange"


def test_cdc_r4_connector_connects_over_tls_and_keeps_secrets_out_of_git() -> None:
    """[CDC-R4] 커넥터는 DB와 레지스트리에 TLS로 붙고, 비밀번호는 Secret에서 환경변수로 받는다."""
    config = connector()
    connect = named(rendered("cdc"), "KafkaConnect", "cdc")["spec"]
    env = {
        e["name"]: e["valueFrom"]["secretKeyRef"]
        for e in connect["template"]["connectContainer"]["env"]
    }

    assert config["database.sslmode"] == "verify-full"
    assert config["database.password"] == "${env:COMMERCE_DB_PASSWORD}"  # 참조 표기다
    assert (
        config["value.converter.basic.auth.user.info"] == "connect:${env:SCHEMA_REGISTRY_PASSWORD}"
    )
    assert env == {
        "COMMERCE_DB_PASSWORD": {"name": "commerce-db-debezium", "key": "password"},
        "SCHEMA_REGISTRY_PASSWORD": {"name": "schema-registry-auth", "key": "connect-password"},
    }
    assert connect["authentication"]["type"] == "scram-sha-512"
    assert connect["tls"]["trustedCertificates"]


def test_cdc_r4_only_the_connector_writes_and_only_streaming_reads_the_topic() -> None:
    """[CDC-R4] 변경 토픽에 쓰는 것은 connect뿐이고, 읽는 것은 streaming뿐이다."""
    assert grants(TOPIC) == {"connect": {"Write", "Describe"}, "streaming": {"Read", "Describe"}}


def test_cdc_r4_connect_image_is_pinned_and_built_from_this_repo() -> None:
    """[CDC-R4] Connect 이미지는 images.yaml의 태그로 고정하고 태그는 Debezium 버전으로 시작한다."""
    images = yaml.safe_load((ROOT / "environments/local/images.yaml").read_text("utf-8"))["images"]
    dockerfile = (ROOT / "connectors/connect-image/Dockerfile").read_text("utf-8")
    connect = named(rendered("cdc"), "KafkaConnect", "cdc")["spec"]
    version = next(
        line.split("=", 1)[1]
        for line in dockerfile.splitlines()
        if line.startswith("ARG DEBEZIUM_VERSION=")
    )

    assert connect["image"] == f"{CONNECT_IMAGE}:{images['connect']}"
    assert images["connect"].startswith(version.removesuffix(".Final") + "-")
    assert connect["template"]["pod"]["imagePullSecrets"] == [{"name": "registry-pull"}]
    assert all("@sha256:" in line for line in dockerfile.splitlines() if line.startswith("FROM "))


def test_cdc_r8_products_job_is_declared_with_the_pinned_streaming_image() -> None:
    """[CDC-R8] silver-products 잡은 선언으로 배포하고 이미지는 streaming의 커밋으로 고정한다."""
    images = yaml.safe_load((ROOT / "environments/local/images.yaml").read_text("utf-8"))["images"]
    deployment = named(rendered(JOB), "FlinkDeployment", JOB)["spec"]
    main = deployment["podTemplate"]["spec"]["containers"][0]
    env = {e["name"]: e.get("value") for e in main["env"]}

    assert deployment["image"] == f"localhost:8444/tidelake/streaming:{images['streaming']}"
    assert deployment["job"]["jarURI"] == "local:///opt/flink/usrlib/silver-products.jar"
    assert env["KAFKA_TOPIC"] == TOPIC
    assert env["KAFKA_GROUP_ID"] == "streaming-silver-products"
    assert env["KAFKA_PASSWORD"] is None


def test_cdc_r8_cdc_parts_that_need_images_follow_the_streaming_switch() -> None:
    """[CDC-R8] 이미지를 받아야 뜨는 Connect와 잡은 잡 셋을 뺄 때 함께 빠지고, 원천 DB는 남는다."""
    docs = manifests.template(manifests.ROOT_CHART, "streamingJobs.enabled=false")
    names = {d["metadata"]["name"] for d in docs if d.get("kind") == "Application"}

    assert "commerce-db" in names
    assert not {"cdc", JOB} & names
