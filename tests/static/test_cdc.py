"""변경 데이터 수집 선언의 검증(CDC-R1~R5, R8, CDCOPS-R1, R4, R6, R9).

실제 동작은 tests/cluster/test_cdc.py가 본다.
"""

import os
import re
import subprocess
import tomllib
from pathlib import Path
from typing import Any

import pytest
import yaml

from tests.static import manifests
from tests.static.manifests import ROOT

Doc = dict[str, Any]

DB_HOST_PORT = 5433
DB_NODE_PORT = 32432
# 원천 테이블과 그 변경 레코드의 이름. 커넥터의 변환 이름은 테이블 이름의 첫 글자를 대문자로 쓴다.
RECORDS = {"products": "ProductChange", "customers": "CustomerChange", "orders": "OrderChange"}
TABLES = tuple(RECORDS)
ALL_TABLES = ", ".join(f"public.{table}" for table in TABLES)
ROLES = {"loadgen", "debezium", "e2e", "migrator"}
DLQ_TOPIC = "commerce.cdc.dlq.v1"
FAULT_USER = "cdc-fault"
CONNECT_IMAGE = "localhost:8444/tidelake/connect"
JOB = "cdc-tables"


def topic(table: str) -> str:
    return f"commerce.cdc.{table}.v1"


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


def pinned_source(table: str) -> Doc:
    """고정한 contracts 커밋의 원천 테이블 정의."""
    lock = tomllib.loads((ROOT / "contracts.lock").read_text(encoding="utf-8"))
    contracts = Path(os.environ.get("CONTRACTS_DIR", ROOT.parent / "contracts"))
    shown = subprocess.run(  # noqa: S603  # 고정된 git 명령이고 커밋 값은 레포의 잠금 파일에서 온다
        ["git", "-C", str(contracts), "show", f"{lock['commit']}:sources.toml"],  # noqa: S607
        capture_output=True,
        text=True,
        check=True,
    )
    source: Doc = tomllib.loads(shown.stdout)["sources"][f"commerce.public.{table}"]
    return source


def connector() -> Doc:
    config: Doc = named(rendered("cdc"), "KafkaConnector", "commerce")["spec"]["config"]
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


def test_cdc_r2_migrator_changes_table_definitions_through_the_owner_role() -> None:
    """[CDC-R2] migrator는 테이블 소유 역할(commerce)에 속해 테이블 정의를 바꾼다.

    역할은 오퍼레이터가 만들고 권한은 소속으로 받으므로 떠 있는 DB에도 반영된다.
    처음 한 번만 도는 초기화 SQL에는 넣지 않는다.
    """
    roles = {role["name"]: role for role in database()["managed"]["roles"]}
    sql = init_sql()

    assert roles["migrator"]["ensure"] == "present"
    assert roles["migrator"]["inRoles"] == ["commerce"]
    assert roles["migrator"].get("inherit", True) is True
    assert not any("migrator" in statement for statement in sql)
    assert not any(role.get("inRoles") for name, role in roles.items() if name != "migrator")


FAKE_KUBECTL = """#!/bin/sh
# 가짜 kubectl. `get secret <이름>`은 MISSING에 없는 이름만 있다고 답하고,
# 나머지 호출은 인자를 기록하고 성공한다.
echo "$*" >> "$CALLS"
if [ "$1" = "--namespace" ] && [ "$3" = "get" ]; then
  name="$5"
  for missing in $MISSING; do
    if [ "$2/$name" = "$missing" ]; then exit 1; fi
  done
  if [ "$6" = "--output" ]; then printf 'c2VjcmV0'; fi
  exit 0
fi
exit 0
"""


def test_cdc_r2_secrets_creates_a_missing_role_secret_on_a_running_cluster(
    tmp_path: Path,
) -> None:
    """[CDC-R2] 다른 계정의 Secret이 이미 있는 클러스터에서도 없는 계정의 Secret을 만든다.

    계정 migrator를 더한 뒤 떠 있는 클러스터에서 up.sh를 다시 실행한 경우다.
    """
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
            "MISSING": "commerce/commerce-db-migrator",
        },
        capture_output=True,
        text=True,
        check=False,
    )
    created = [c for c in calls.read_text(encoding="utf-8").splitlines() if "create secret" in c]

    assert done.returncode == 0, done.stderr
    assert len(created) == 1, created
    assert created[0].startswith("create secret generic commerce-db-migrator --namespace commerce")
    assert "--from-literal=username=migrator" in created[0]


def test_cdc_r2_roles_are_granted_only_what_they_need() -> None:
    """[CDC-R2] loadgen은 테이블 셋의 읽기와 쓰기, 커넥터와 e2e는 읽기만 받는다."""
    sql = init_sql()
    granted = [statement for statement in sql if statement.startswith("GRANT")]

    assert f"GRANT SELECT, INSERT, UPDATE, DELETE ON {ALL_TABLES} TO loadgen" in granted
    assert f"GRANT SELECT ON {ALL_TABLES} TO debezium, e2e" in granted
    assert "GRANT CONNECT ON DATABASE commerce TO loadgen, debezium, e2e" in granted
    assert "GRANT USAGE ON SCHEMA public TO loadgen, debezium, e2e" in granted
    assert len(granted) == 4
    assert not any("ALL" in statement or "CREATE ON" in statement for statement in granted)


@pytest.mark.parametrize("table", TABLES)
def test_cdc_r3_source_table_is_created_as_the_pinned_contract_defines(table: str) -> None:
    """[CDC-R3] 원천 테이블의 컬럼, 타입, null 허용, 기본 키가 고정한 contracts의 정의와 같다."""
    source = pinned_source(table)
    columns = ", ".join(
        f"{c['name']} {c['type']}" + ("" if c["nullable"] else " NOT NULL")
        for c in source["columns"]
    )
    key = ", ".join(source["primary_key"])
    expected = f"CREATE TABLE public.{table} ({columns}, PRIMARY KEY ({key}))"

    assert expected in init_sql()
    # 삭제 레코드가 지워지기 전의 행 전체를 싣는다(CDC-R6).
    assert f"ALTER TABLE public.{table} REPLICA IDENTITY FULL" in init_sql()
    assert f"ALTER TABLE public.{table} OWNER TO commerce" in init_sql()


def test_cdc_r3_only_the_contract_tables_are_created_and_published() -> None:
    """[CDC-R3] 원천 DB에 만드는 테이블과 변경을 내보내는 테이블은 계약의 원천 셋뿐이다."""
    created = [s.split()[2] for s in init_sql() if s.startswith("CREATE TABLE")]

    assert sorted(created) == sorted(f"public.{table}" for table in TABLES)
    assert f"CREATE PUBLICATION commerce_cdc FOR TABLE {ALL_TABLES}" in init_sql()
    # 외래 키를 걸면 주문이 있는 상품과 회원을 지울 수 없어 삭제의 변경 레코드가 생기지 않는다.
    assert not any("REFERENCES" in statement for statement in init_sql())


@pytest.mark.parametrize("table", TABLES)
def test_cdc_r5_database_starts_with_rows_for_the_first_snapshot(table: str) -> None:
    """[CDC-R5] 원천 DB는 테이블마다 100건을 가진 채로 만들어져, 커넥터가 처음 읽을 행이 있다."""
    seeds = [s for s in init_sql() if s.startswith(f"INSERT INTO public.{table} ")]

    assert len(seeds) == 1
    assert "generate_series(1, 100)" in seeds[0]
    assert seeds[0].startswith(
        f"INSERT INTO public.{table} SELECT 'seed-' || lpad(i::text, 6, '0'),"
    )


def test_cdc_r4_connector_is_declared_and_writes_to_the_contract_topic() -> None:
    """[CDC-R4] 커넥터는 선언으로 배포하고, 테이블 셋의 변경을 계약의 토픽에 쓴다."""
    connect = named(rendered("cdc"), "KafkaConnect", "cdc")
    resource = named(rendered("cdc"), "KafkaConnector", "commerce")
    config = connector()
    topics = {
        d["spec"].get("topicName", d["metadata"]["name"])
        for d in rendered("kafka")
        if d.get("kind") == "KafkaTopic"
    }

    assert connect["metadata"]["annotations"]["strimzi.io/use-connector-resources"] == "true"
    assert resource["metadata"]["labels"]["strimzi.io/cluster"] == "cdc"
    assert resource["spec"]["class"] == "io.debezium.connector.postgresql.PostgresConnector"
    assert resource["spec"]["autoRestart"] == {"enabled": True}
    assert config["table.include.list"] == ",".join(f"public.{table}" for table in TABLES)
    assert config["publication.name"] == "commerce_cdc"
    assert config["publication.autocreate.mode"] == "disabled"
    # 복제 슬롯은 하나다. 테이블마다 두면 변경이 없는 테이블의 슬롯이 WAL을 붙잡는다.
    assert config["slot.name"] == "debezium_commerce"
    assert [doc["kind"] for doc in rendered("cdc")].count("KafkaConnector") == 1
    route = re.compile(config["transforms.route.regex"])
    for table in TABLES:
        routed = route.sub(
            config["transforms.route.replacement"].replace("$1", r"\1"),
            f"commerce.public.{table}",
        )
        assert routed == topic(table)
        assert topic(table) in topics


@pytest.mark.parametrize("table", TABLES)
def test_cdc_r4_connector_sets_the_key_and_schema_name_per_table(table: str) -> None:
    """[CDC-R4] 커넥터는 테이블마다 기본 키를 메시지 키로 쓴다.

    스키마 이름은 계약의 레코드 이름이다.
    """
    config = connector()
    transforms = config["transforms"].split(",")
    key, name = f"key{table.capitalize()}", f"name{table.capitalize()}"

    assert config[f"predicates.{table}.type"].endswith(".TopicNameMatches")
    assert re.fullmatch(config[f"predicates.{table}.pattern"], f"commerce.public.{table}")
    assert table in config["predicates"].split(",")
    assert config[f"transforms.{key}.predicate"] == table
    assert config[f"transforms.{key}.field"] == pinned_source(table)["primary_key"][0]
    assert config[f"transforms.{name}.predicate"] == table
    assert config[f"transforms.{name}.schema.name"] == f"etl.commerce.cdc.v1.{RECORDS[table]}"
    # 테이블을 가리는 기준이 바꾸기 전의 토픽 이름이라, 이름을 바꾸는 변환보다 앞에 있어야 한다.
    assert transforms.index(key) < transforms.index("route")
    assert transforms.index(name) < transforms.index("route")


def test_cdc_r4_connector_never_registers_schemas() -> None:
    """[CDC-R4] 커넥터는 스키마를 등록하지 않고 레지스트리의 최신 스키마(계약)로만 쓴다."""
    config = connector()

    assert config["value.converter"] == "io.confluent.connect.avro.AvroConverter"
    assert config["value.converter.auto.register.schemas"] is False
    assert config["value.converter.use.latest.version"] is True
    assert config["value.converter.schema.registry.url"].startswith("https://")
    assert config["value.converter.latest.compatibility.strict"] is True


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


@pytest.mark.parametrize("table", TABLES)
def test_cdc_r4_only_the_connector_and_the_fault_account_write_the_topic(table: str) -> None:
    """[CDC-R4] 변경 토픽에 쓰는 것은 connect와 결함 주입 계정뿐이고, 읽는 것은 streaming뿐이다.

    e2e는 끝 위치만 본다(CDCOPS-R4).
    """
    assert grants(topic(table)) == {
        "connect": {"Write", "Describe"},
        FAULT_USER: {"Write", "Describe"},
        "streaming": {"Read", "Describe"},
        "e2e": {"Describe"},
    }


def kafka_user(name: str) -> Doc:
    return named(rendered("kafka"), "KafkaUser", name)


def test_cdcops_r4_fault_account_writes_only_to_the_cdc_topics() -> None:
    """[CDCOPS-R4] cdc-fault는 CDC 토픽 셋에 쓰기만 하고 그 밖의 토픽과 그룹에는 닿지 못한다."""
    user = kafka_user(FAULT_USER)["spec"]
    acls = user["authorization"]["acls"]

    assert user["authentication"]["type"] == "scram-sha-512"
    assert sorted(acl["resource"]["name"] for acl in acls) == sorted(topic(t) for t in TABLES)
    for acl in acls:
        assert acl["resource"]["type"] == "topic"
        assert acl["resource"]["patternType"] == "literal"
        assert sorted(acl["operations"]) == ["Describe", "Write"]


def test_cdcops_r4_cdc_quarantine_topic_is_written_by_streaming_and_read_by_e2e() -> None:
    """[CDCOPS-R4] 변경 레코드의 격리 토픽은 streaming만 쓰고 e2e만 읽는다."""
    topics = {
        d["spec"].get("topicName", d["metadata"]["name"]): d["spec"]
        for d in rendered("kafka")
        if d.get("kind") == "KafkaTopic"
    }

    assert DLQ_TOPIC in topics
    # 사람이 보고 조치할 시간을 두려고 행동 이벤트의 격리 토픽과 같이 7일 둔다.
    assert topics[DLQ_TOPIC]["config"]["retention.ms"] == 604800000
    assert "cleanup.policy" not in topics[DLQ_TOPIC]["config"]
    assert grants(DLQ_TOPIC) == {
        "streaming": {"Write", "Describe"},
        "e2e": {"Read", "Describe"},
    }


def test_cdcops_r1_cdc_job_quarantines_to_the_cdc_topic() -> None:
    """[CDCOPS-R1] cdc-tables 잡은 격리 레코드를 변경 레코드의 격리 토픽으로 보낸다."""
    deployment = named(rendered(JOB), "FlinkDeployment", JOB)["spec"]
    main = deployment["podTemplate"]["spec"]["containers"][0]
    env = {e["name"]: e.get("value") for e in main["env"]}

    assert env["KAFKA_DLQ_TOPIC"] == DLQ_TOPIC


def contract_columns() -> str:
    return ",".join(
        rf"public\.{table}\.{column['name']}"
        for table in TABLES
        for column in pinned_source(table)["columns"]
    )


def test_cdcops_r6_connector_sends_only_the_contract_columns() -> None:
    """[CDCOPS-R6] 커넥터는 계약(sources.toml)에 있는 컬럼만 싣는다."""
    config = connector()
    patterns = config["column.include.list"].split(",")

    assert config["column.include.list"] == contract_columns()
    # 앞뒤가 고정된 정규식이다. 계약의 컬럼은 맞고, 원천에 더한 컬럼은 맞지 않는다.
    assert any(re.fullmatch(p, "public.products.price") for p in patterns)
    assert not any(re.fullmatch(p, "public.products.price_note") for p in patterns)
    assert not any(re.fullmatch(p, "public.products.added_by_migrator") for p in patterns)


def test_cdcops_r9_slot_retains_at_most_1gb_of_wal() -> None:
    """[CDCOPS-R9] 원천 DB는 복제 슬롯이 붙잡는 WAL을 1GB로 제한한다."""
    parameters = database()["postgresql"]["parameters"]

    assert parameters["max_slot_wal_keep_size"] == "1GB"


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


def test_cdc_r8_cdc_job_is_declared_with_the_pinned_streaming_image() -> None:
    """[CDC-R8] cdc-tables 잡은 선언으로 배포하고 이미지는 streaming의 커밋으로 고정한다."""
    images = yaml.safe_load((ROOT / "environments/local/images.yaml").read_text("utf-8"))["images"]
    deployment = named(rendered(JOB), "FlinkDeployment", JOB)["spec"]
    main = deployment["podTemplate"]["spec"]["containers"][0]
    env = {e["name"]: e.get("value") for e in main["env"]}

    assert deployment["image"] == f"localhost:8444/tidelake/streaming:{images['streaming']}"
    assert deployment["job"]["jarURI"] == "local:///opt/flink/usrlib/cdc-tables.jar"
    # 잡은 토픽을 계약에서 찾는다. 선언에는 원천 이름만 준다.
    assert env["CDC_SOURCES"] == ",".join(f"commerce.public.{table}" for table in TABLES)
    assert "KAFKA_TOPIC" not in env
    assert env["KAFKA_GROUP_ID"] == "streaming-cdc-tables"
    assert env["KAFKA_PASSWORD"] is None


def test_cdc_r8_cdc_parts_that_need_images_follow_the_streaming_switch() -> None:
    """[CDC-R8] 이미지를 받아야 뜨는 Connect와 잡은 잡 셋을 뺄 때 함께 빠지고, 원천 DB는 남는다."""
    docs = manifests.template(manifests.ROOT_CHART, "streamingJobs.enabled=false")
    names = {d["metadata"]["name"] for d in docs if d.get("kind") == "Application"}

    assert "commerce-db" in names
    assert not {"cdc", JOB} & names


# 2026-12-28 실측: 힙 밖(메타스페이스·코드·스레드·할당기)이 약 250Mi를 쓴다.
# 힙 384Mi와 합쳐 상한 640Mi에 닿아 스냅숏 직후 OOMKilled됐다. 힙 밖에 320Mi 이상을 남긴다.
CONNECT_OFF_HEAP_MEBIBYTES = 320
# 보낸 위치를 저장하는 주기다. 저장 전에 죽으면 다시 뜬 커넥터가 스냅숏을 새로 떠,
# 그 사이의 삭제가 빠진다.
CONNECT_OFFSET_FLUSH_MS = 10_000


def mebibytes(quantity: str) -> int:
    """`640Mi`(Kubernetes)나 `256m`(JVM)을 MiB 수로 바꾼다."""
    match = re.fullmatch(r"(\d+)(Mi|m)", quantity)
    assert match, quantity
    return int(match.group(1))


def test_cdcops_r10_connect_leaves_room_below_the_memory_limit_for_off_heap_use() -> None:
    """[CDCOPS-R10] 커넥터는 스냅숏 도중에 메모리 상한으로 죽지 않게 힙 밖 몫을 남긴다."""
    connect = named(rendered("cdc"), "KafkaConnect", "cdc")["spec"]
    limit = mebibytes(connect["resources"]["limits"]["memory"])
    heap = mebibytes(connect["jvmOptions"]["-Xmx"])

    assert connect["jvmOptions"]["-Xms"] == connect["jvmOptions"]["-Xmx"]
    assert limit - heap >= CONNECT_OFF_HEAP_MEBIBYTES


def test_cdcops_r10_connect_saves_its_position_within_ten_seconds() -> None:
    """[CDCOPS-R10] 커넥터는 보낸 위치를 10초 안에 저장해 스냅숏을 다시 뜨는 구간을 줄인다."""
    config = named(rendered("cdc"), "KafkaConnect", "cdc")["spec"]["config"]

    assert config["offset.flush.interval.ms"] <= CONNECT_OFFSET_FLUSH_MS
