"""관측성 선언의 검증(OBS-R1~R11). 실제로 모으는지는 tests/cluster/test_monitoring.py가 본다."""

import configparser
import json
from typing import Any

import yaml

from tests.static import manifests
from tests.static.manifests import ROOT

GRAFANA_HOST_PORT = 8446
GRAFANA_NODE_PORT = 32446
JOBS = ("bronze-behavior", "silver-behavior", "gold-behavior", "cdc-tables")

Doc = dict[str, Any]


def application(name: str) -> Doc:
    found = [app for app in manifests.applications() if app["metadata"]["name"] == name]
    assert found, f"Application {name}이 없다"
    return found[0]


def stack() -> list[Doc]:
    return manifests.render_application(application("monitoring"))


def config() -> list[Doc]:
    return manifests.render_application(application("monitoring-config"))


def dashboards() -> list[Doc]:
    return manifests.render_application(application("monitoring-dashboards"))


def wave(name: str) -> int:
    return int(application(name)["metadata"]["annotations"]["argocd.argoproj.io/sync-wave"])


def named(docs: list[Doc], kind: str, name: str) -> Doc:
    found = [d for d in docs if d.get("kind") == kind and d["metadata"]["name"] == name]
    assert found, f"{kind}/{name}이 없다"
    return found[0]


def of_kind(docs: list[Doc], kind: str) -> list[Doc]:
    return [d for d in docs if d.get("kind") == kind]


def test_obs_r1_collector_scrapes_every_15_seconds_and_reads_declared_targets() -> None:
    """[OBS-R1] 수집기는 Argo CD가 반영하고, 15초마다 선언한 수집 대상을 모두 읽는다."""
    prometheus = of_kind(stack(), "Prometheus")[0]["spec"]
    monitors = {m["metadata"]["name"]: m["spec"] for m in of_kind(config(), "PodMonitor")}

    assert prometheus["scrapeInterval"] == "15s"
    # 비어 있는 선택자는 모든 수집 선언과 규칙을 읽는다는 뜻이다.
    assert prometheus["podMonitorSelector"] == {}
    assert prometheus["podMonitorNamespaceSelector"] == {}
    assert prometheus["ruleSelector"] == {}
    assert set(monitors) == {"streaming-jobs", "kafka-exporter", "cdc-connect", "commerce-db"}
    for spec in monitors.values():
        assert [e["interval"] for e in spec["podMetricsEndpoints"]] == ["15s"]


def test_obs_r2_every_streaming_job_exposes_its_metrics_to_the_collector() -> None:
    """[OBS-R2] 잡 셋은 지표를 Prometheus 형식으로 내고, 수집 선언이 그 포트를 읽는다."""
    monitor = named(config(), "PodMonitor", "streaming-jobs")["spec"]
    endpoint = monitor["podMetricsEndpoints"][0]

    assert monitor["namespaceSelector"] == {"matchNames": ["flink"]}
    assert monitor["selector"] == {"matchLabels": {"type": "flink-native-kubernetes"}}
    assert "app" in monitor["podTargetLabels"]
    for job in JOBS:
        deployment = named(manifests.render_application(application(job)), "FlinkDeployment", job)
        settings = deployment["spec"]["flinkConfiguration"]
        main = deployment["spec"]["podTemplate"]["spec"]["containers"][0]
        ports = {p["name"]: p["containerPort"] for p in main["ports"]}
        assert settings["metrics.reporter.prom.factory.class"] == (
            "org.apache.flink.metrics.prometheus.PrometheusReporterFactory"
        )
        assert ports[endpoint["port"]] == int(settings["metrics.reporter.prom.port"])


def test_obs_r3_kafka_exporter_reports_the_streaming_groups_and_commerce_topics() -> None:
    """[OBS-R3] Kafka Exporter가 `streaming-*` 그룹의 밀린 건수와 토픽의 오프셋을 내고, 수집된다."""
    kafka = named(manifests.render_application(application("kafka")), "Kafka", "tidelake")
    exporter = kafka["spec"]["kafkaExporter"]
    monitor = named(config(), "PodMonitor", "kafka-exporter")["spec"]

    assert exporter["groupRegex"] == "streaming-.*"
    assert exporter["topicRegex"] == r"commerce\..*"
    assert monitor["namespaceSelector"] == {"matchNames": ["kafka"]}
    # Strimzi가 Exporter의 Pod에 붙이는 라벨과 포트 이름이다.
    assert monitor["selector"] == {"matchLabels": {"strimzi.io/name": "tidelake-kafka-exporter"}}
    assert monitor["podMetricsEndpoints"][0]["port"] == "tcp-prometheus"


def test_obs_r4_container_usage_and_restarts_are_collected() -> None:
    """[OBS-R4] 컨테이너의 CPU·쓰로틀링·메모리(cAdvisor)와 재시작 횟수를 모은다."""
    docs = stack()
    kubelet = named(docs, "ServiceMonitor", "monitoring-kubelet")["spec"]
    cadvisor = [e for e in kubelet["endpoints"] if e.get("path") == "/metrics/cadvisor"]
    dropped = [r["regex"] for r in cadvisor[0]["metricRelabelings"] if r.get("action") == "drop"]

    assert len(cadvisor) == 1
    # 차트의 기본값은 쓰로틀링 지표를 버린다. 버리는 목록에 들어 있지 않아야 한다.
    assert not any("cfs_throttled" in regex for regex in dropped)
    assert named(docs, "ServiceMonitor", "monitoring-kube-state-metrics")
    assert named(docs, "Deployment", "monitoring-kube-state-metrics")


def grafana_ini() -> configparser.ConfigParser:
    parsed = configparser.ConfigParser()
    parsed.read_string(named(stack(), "ConfigMap", "monitoring-grafana")["data"]["grafana.ini"])
    return parsed


def test_obs_r5_screen_is_reachable_from_the_host_over_tls_with_login_only() -> None:
    """[OBS-R5] 조회 화면은 호스트의 8446에서 HTTPS와 로그인으로만 닿는다."""
    kind = yaml.safe_load((ROOT / "kind/cluster.yaml").read_text(encoding="utf-8"))
    mappings = [m for node in kind["nodes"] for m in node["extraPortMappings"]]
    docs = stack()
    service = named(docs, "Service", "monitoring-grafana")["spec"]
    ini = grafana_ini()
    pki = manifests.render_application(application("pki"))
    certificate = named(pki, "Certificate", "grafana-tls")
    grafana = named(docs, "Deployment", "monitoring-grafana")["spec"]["template"]["spec"]
    admin = [
        env["valueFrom"]["secretKeyRef"]["name"]
        for container in grafana["containers"]
        for env in container.get("env", [])
        if env["name"] == "GF_SECURITY_ADMIN_PASSWORD"
    ]

    assert {
        "containerPort": GRAFANA_NODE_PORT,
        "hostPort": GRAFANA_HOST_PORT,
        "listenAddress": "127.0.0.1",
    } in mappings
    assert [p.get("nodePort") for p in service["ports"]] == [GRAFANA_NODE_PORT]
    assert ini["server"]["protocol"] == "https"
    assert ini["auth.anonymous"]["enabled"] == "false"
    assert certificate["metadata"]["namespace"] == "monitoring"
    assert "localhost" in certificate["spec"]["dnsNames"]
    # 관리자 비밀번호는 차트의 기본값이 아니라 scripts/secrets.sh가 만든 Secret에서 온다(INFRA-R14).
    assert admin == ["grafana-admin"]
    # 수집기의 조회 API는 클러스터 안에서만 닿는다. 밖에서는 화면의 인증을 거쳐 부른다.
    for name in ("monitoring-prometheus", "monitoring-kube-state-metrics"):
        assert named(docs, "Service", name)["spec"].get("type", "ClusterIP") == "ClusterIP"


def test_obs_r6_dashboards_come_from_git_and_cannot_be_saved_from_the_screen() -> None:
    """[OBS-R6] 대시보드 두 장은 선언에서 오고, 화면에서 고친 것은 저장되지 않는다."""
    boards = named(dashboards(), "ConfigMap", "grafana-dashboards")["data"]
    parsed = {name: json.loads(text) for name, text in boards.items()}
    settings = named(stack(), "ConfigMap", "monitoring-grafana")["data"]
    providers = yaml.safe_load(settings["dashboardproviders.yaml"])["providers"]
    sources = yaml.safe_load(settings["datasources.yaml"])["datasources"]
    grafana = named(stack(), "Deployment", "monitoring-grafana")["spec"]["template"]["spec"]
    mounted = {v["configMap"]["name"] for v in grafana["volumes"] if "configMap" in v}

    assert {board["uid"] for board in parsed.values()} == {
        "tidelake-pipeline",
        "tidelake-resources",
    }
    assert [p["allowUiUpdates"] for p in providers] == [False]
    assert "grafana-dashboards" in mounted
    uids = {source["uid"] for source in sources}
    for board in parsed.values():
        assert board["panels"]
        for panel in board["panels"]:
            assert panel["datasource"]["uid"] in uids
            assert all(target["expr"] for target in panel["targets"])


def test_obs_r7_alert_rules_are_declared_with_their_thresholds() -> None:
    """[OBS-R7] 경보 규칙 셋(잡이 실행 중이 아님, 체크포인트 연속 실패, lag이 줄지 않음)."""
    rule = named(config(), "PrometheusRule", "streaming")["spec"]
    alerts = [r for group in rule["groups"] for r in group["rules"]]
    by_name: dict[str, list[Doc]] = {}
    for alert in alerts:
        by_name.setdefault(alert["alert"], []).append(alert)

    assert set(by_name) == {
        "StreamingJobNotRunning",
        "CheckpointsFailing",
        "ConsumerLagNotShrinking",
    }
    not_running = by_name["StreamingJobNotRunning"]
    assert [a["for"] for a in not_running] == ["2m"] * len(JOBS)
    # 어느 잡의 경보인지 라벨로 가린다.
    assert {a["labels"]["app"] for a in not_running} == set(JOBS)
    for alert in not_running:
        assert f'app="{alert["labels"]["app"]}"' in alert["expr"]
    assert ">= 3" in by_name["CheckpointsFailing"][0]["expr"]
    assert "[10m]" in by_name["ConsumerLagNotShrinking"][0]["expr"]


def test_obs_r8_metrics_are_kept_for_two_days_on_a_persistent_volume() -> None:
    """[OBS-R8] 지표는 2일 동안 보존하고 영구 볼륨에 둔다."""
    prometheus = of_kind(stack(), "Prometheus")[0]["spec"]

    assert prometheus["retention"] == "2d"
    claim = prometheus["storage"]["volumeClaimTemplate"]["spec"]
    assert claim["resources"]["requests"]["storage"]


def test_obs_r6_dashboards_are_applied_no_later_than_the_screen_that_mounts_them() -> None:
    """[OBS-R6] 화면의 Pod가 붙이는 대시보드 ConfigMap은 화면보다 늦은 순서에 있지 않다.

    늦으면 새 클러스터에서 화면이 뜨지 못해 반영이 다음 순서로 넘어가지 않는다(2026-12-24).
    """
    deployment = named(stack(), "Deployment", "monitoring-grafana")
    mounted = {
        v["configMap"]["name"]
        for v in deployment["spec"]["template"]["spec"]["volumes"]
        if "configMap" in v
    }
    owners = {
        doc["metadata"]["name"]: name
        for name in ("monitoring", "monitoring-dashboards", "monitoring-config")
        for doc in of_kind(manifests.render_application(application(name)), "ConfigMap")
    }

    assert "grafana-dashboards" in mounted
    for config_map in mounted:
        assert config_map in owners, config_map
        assert wave(owners[config_map]) <= wave("monitoring"), config_map
    assert not of_kind(config(), "ConfigMap")


def cdc() -> list[Doc]:
    return manifests.render_application(application("cdc"))


def commerce_db() -> Doc:
    return named(manifests.render_application(application("commerce-db")), "Cluster", "commerce-db")


def test_obs_r9_connect_exposes_connector_and_task_status_to_the_collector() -> None:
    """[OBS-R9] Connect가 커넥터와 태스크의 상태를 9404로 내고, 수집 선언이 그 포트를 읽는다."""
    docs = cdc()
    connect = named(docs, "KafkaConnect", "cdc")["spec"]
    metrics = connect["metricsConfig"]
    reference = metrics["valueFrom"]["configMapKeyRef"]
    rules = yaml.safe_load(named(docs, "ConfigMap", reference["name"])["data"][reference["key"]])
    names = {rule.get("name") for rule in rules["rules"]}
    monitor = named(config(), "PodMonitor", "cdc-connect")["spec"]

    assert metrics["type"] == "jmxPrometheusExporter"
    assert reference["name"] == "cdc-connect-metrics"
    assert {"kafka_connect_connector_status", "kafka_connect_connector_task_status"} <= names
    # 클라이언트 지표(생산자·소비자)는 계열 수와 힙 사용을 줄이려고 뺀다.
    assert not any("producer" in r["pattern"] or "consumer" in r["pattern"] for r in rules["rules"])
    assert monitor["namespaceSelector"] == {"matchNames": ["kafka"]}
    # Strimzi가 Connect의 Pod에 붙이는 라벨과 지표 포트(9404)의 이름이다.
    assert monitor["selector"] == {
        "matchLabels": {"strimzi.io/cluster": "cdc", "strimzi.io/kind": "KafkaConnect"}
    }
    assert monitor["podMetricsEndpoints"][0]["port"] == "tcp-prometheus"


def test_obs_r10_slot_metrics_are_scraped_over_tls_from_the_source_database() -> None:
    """[OBS-R10] 원천 DB의 지표(복제 슬롯 포함)를 서버 인증서와 로컬 CA로 TLS로 읽는다."""
    database = commerce_db()["spec"]
    monitor = named(config(), "PodMonitor", "commerce-db")["spec"]
    endpoint = monitor["podMetricsEndpoints"][0]
    tls = endpoint["tlsConfig"]

    assert database["monitoring"]["tls"] == {"enabled": True}
    assert monitor["namespaceSelector"] == {"matchNames": ["commerce"]}
    assert monitor["selector"] == {"matchLabels": {"cnpg.io/cluster": "commerce-db"}}
    assert endpoint["port"] == "metrics"
    assert endpoint["scheme"] == "https"
    assert tls["serverName"] == "commerce-db-rw.commerce.svc"
    assert tls["ca"]["secret"]["key"] == "ca.crt"
    assert not tls.get("insecureSkipVerify", False)


def test_obs_r10_server_certificate_names_the_address_the_collector_checks() -> None:
    """[OBS-R10] 수집기가 확인하는 이름이 원천 DB 서버 인증서에 있고, CA 사본은 로컬 CA의 것이다."""
    pki = manifests.render_application(application("pki"))
    server = named(pki, "Certificate", "commerce-db-tls")["spec"]
    tls = named(config(), "PodMonitor", "commerce-db")["spec"]["podMetricsEndpoints"][0]
    ca_secret = tls["tlsConfig"]["ca"]["secret"]["name"]
    holders = {
        d["spec"]["secretName"]: d
        for d in pki
        if d.get("kind") == "Certificate" and d["metadata"]["namespace"] == "monitoring"
    }

    assert tls["tlsConfig"]["serverName"] in server["dnsNames"]
    assert ca_secret in holders
    assert holders[ca_secret]["spec"]["issuerRef"]["name"] == server["issuerRef"]["name"]


def cdc_alerts() -> dict[str, Doc]:
    rule = named(config(), "PrometheusRule", "cdc")["spec"]
    return {r["alert"]: r for group in rule["groups"] for r in group["rules"]}


def test_obs_r11_connector_alert_fires_after_two_minutes_without_a_running_task() -> None:
    """[OBS-R11] 커넥터에 실행 중인 태스크가 없는 상태가 2분이면 경보가 발화한다.

    경보 이름은 CdcConnectorNotRunning이다.
    """
    alert = cdc_alerts()["CdcConnectorNotRunning"]

    # 지표가 없어도(Connect가 내려감) 발화하도록 absent로 쓴다.
    assert alert["expr"] == (
        'absent(kafka_connect_connector_task_status{connector="commerce",status="running"} == 1)'
    )
    assert alert["for"] == "2m"
    assert alert["labels"]["connector"] == "commerce"


def test_obs_r11_slot_alert_fires_after_one_minute_above_64_mib() -> None:
    """[OBS-R11] 슬롯이 붙잡은 WAL이 64MiB를 넘는 상태가 1분이면 경보가 발화한다.

    경보 이름은 ReplicationSlotWalRetained다.
    """
    alert = cdc_alerts()["ReplicationSlotWalRetained"]

    assert alert["expr"] == (
        'cnpg_pg_replication_slots_pg_wal_lsn_diff{slot_name="debezium_commerce"}'
        " > 64 * 1024 * 1024"
    )
    assert alert["for"] == "1m"
    assert set(cdc_alerts()) == {"CdcConnectorNotRunning", "ReplicationSlotWalRetained"}


def test_obs_r6_pipeline_dashboard_shows_the_connector_and_the_slot() -> None:
    """[OBS-R6] 파이프라인 대시보드에 커넥터 상태와 슬롯이 붙잡은 WAL 패널이 있다."""
    boards = named(dashboards(), "ConfigMap", "grafana-dashboards")["data"]
    pipeline = json.loads(boards["pipeline.json"])
    expressions = [t["expr"] for panel in pipeline["panels"] for t in panel["targets"]]
    ids = [panel["id"] for panel in pipeline["panels"]]

    assert any("kafka_connect_connector_task_status" in e for e in expressions)
    assert any("cnpg_pg_replication_slots_pg_wal_lsn_diff" in e for e in expressions)
    assert len(ids) == len(set(ids))
