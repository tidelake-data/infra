#!/usr/bin/env bash
# 로컬 클러스터와 모든 구성 요소를 띄운다(INFRA-R1). 다시 실행해도 결과가 같다(INFRA-R3).
#
# 직접 하는 일은 클러스터 생성, Argo CD 설치, 루트 Application 적용, 로컬 Secret 생성,
# 잡과 Connect의 이미지를 저장소에 올리는 것뿐이다.
# 나머지는 Argo CD가 GitHub의 선언에서 반영한다(INFRA-R10).
# 기본으로 main을 따라가므로, 띄운 뒤에는 main에 머지된 선언이 다시 실행하지 않아도 반영된다(INFRA-R24).
#
# 환경변수:
#   REVISION    Argo CD가 읽을 브랜치나 커밋(40자). 기본은 main.
#               브랜치는 계속 따라가고 커밋은 거기에 고정한다. 둘 다 push되어 있어야 한다
#   UP_TIMEOUT  루트 Application 적용 뒤 준비를 기다리는 시간(초). 기본 1500
#   UP_READY_STREAK  마지막에 Application 전체가 5초 간격으로 연속 몇 번 준비돼야 하는지. 기본 12(1분)
#   STREAMING_JOBS  false면 스트리밍 잡 셋을 빼고 띄운다. 기본 true.
#               잡 셋까지의 자원 요청이 들어가지 않는 곳(GitHub 러너)에서 쓴다
#   CDC_CONNECTOR_STATE  변경 수집 커넥터의 상태. running(기본)이나 stopped.
#               stopped로 띄우면 커넥터가 멈춰 복제 슬롯이 WAL을 붙잡는다(CDCOPS-R8, OBS-R11)
set -euo pipefail

# shellcheck source=scripts/cluster.sh
source "$(dirname "$0")/cluster.sh"
# shellcheck source=scripts/revision.sh
source "$(dirname "$0")/revision.sh"
# shellcheck source=scripts/wait.sh
source "$(dirname "$0")/wait.sh"
cd "$REPO_ROOT"

STREAMING_JOBS="${STREAMING_JOBS:-true}"
if [[ "$STREAMING_JOBS" != true && "$STREAMING_JOBS" != false ]]; then
  log "STREAMING_JOBS는 true나 false여야 한다(받은 값: $STREAMING_JOBS)"
  exit 1
fi
CDC_CONNECTOR_STATE="${CDC_CONNECTOR_STATE:-running}"
if [[ "$CDC_CONNECTOR_STATE" != running && "$CDC_CONNECTOR_STATE" != stopped ]]; then
  log "CDC_CONNECTOR_STATE는 running이나 stopped여야 한다(받은 값: $CDC_CONNECTOR_STATE)"
  exit 1
fi
REVISION="${REVISION:-main}"
REPO_URL="$(awk '$1 == "repoURL:" {print $2}' argocd/root/values.yaml)"
# 따라가는 커밋에서 꺼낸 선언을 두는 곳. 이미지와 스키마는 여기 것으로 채운다.
DECLARED_DIR="$LOCAL_DIR/declared"
UP_TIMEOUT="${UP_TIMEOUT:-1500}"
# 준비 판정을 다시 보기까지의 간격(초).
UP_POLL_INTERVAL=5
# 마지막 판정이 연속으로 참이어야 하는 횟수. 12번이면 1분 동안 흔들리지 않아야 준비 완료다.
# 한 순간 준비됐다가 Pod가 재시작하며 다시 흔들려 기동 직후의 테스트가 실패했다(2026-12-27).
UP_READY_STREAK="${UP_READY_STREAK:-12}"

chart_field() {
  awk -F'"' -v key="$1" '$1 ~ "^" key " *= *$" {print $2}' platform/argocd/chart.toml
}

require_pushed_revision() {
  if pins_commit; then
    git fetch --quiet origin
    if [[ -z "$(git branch --remotes --contains "$REVISION" 2>/dev/null)" ]]; then
      log "커밋 $REVISION 이 원격에 없다. Argo CD는 push된 커밋만 읽는다. 브랜치에 push한 뒤 다시 실행한다."
      exit 1
    fi
  elif [[ -z "$(target_commit)" ]]; then
    log "브랜치 $REVISION 이 원격($REPO_URL)에 없다. push한 뒤 다시 실행한다."
    exit 1
  fi
  if [[ -n "$(git status --porcelain -- argocd platform charts environments)" ]]; then
    log "경고: 커밋하지 않은 선언 변경이 있다. 이 변경은 클러스터에 반영되지 않는다."
  fi
}

# 이미지 커밋과 계약 버전은 클러스터가 읽는 것과 같은 커밋의 선언에서 꺼낸다.
# 체크아웃이 main보다 뒤처져 있어도 결과가 같다(INFRA-R24).
fetch_declared() {
  local commit
  commit="$(target_commit)"
  mkdir -p "$DECLARED_DIR"
  declared_file "$commit" environments/local/images.yaml >"$DECLARED_DIR/images.yaml"
  declared_file "$commit" contracts.lock >"$DECLARED_DIR/contracts.lock"
  # Connect 이미지를 만드는 파일도 같은 커밋의 것을 쓴다.
  mkdir -p "$DECLARED_DIR/connect-image"
  declared_file "$commit" connectors/connect-image/Dockerfile >"$DECLARED_DIR/connect-image/Dockerfile"
  declared_file "$commit" connectors/connect-image/pom.xml >"$DECLARED_DIR/connect-image/pom.xml"
}

ensure_cluster() {
  mkdir -p "$LOCAL_DIR"
  if kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
    log "클러스터가 이미 있다"
    kind export kubeconfig --name "$CLUSTER_NAME" >/dev/null
  else
    log "클러스터를 만든다"
    kind create cluster --config kind/cluster.yaml --wait 180s
  fi
}

install_argocd() {
  log "Argo CD를 설치한다"
  helm upgrade --install argocd "$(chart_field chart)" \
    --repo "$(chart_field repo)" --version "$(chart_field version)" \
    --namespace argocd --create-namespace \
    --values environments/local/argocd.values.yaml \
    --wait --timeout 10m >/dev/null
}

# 다른 커밋의 반영이 끝나지 않고 걸려 있으면 끝낸다. 준비되지 않는 구성 요소를 기다리는 반영은
# 끝나지 않고, 그동안에는 그것을 고친 커밋도 반영되지 않기 때문이다.
end_stale_sync() {
  local running
  running="$(kubectl --namespace argocd get application root --ignore-not-found --output \
    'jsonpath={.status.operationState.phase} {.status.operationState.operation.sync.revision}')"
  if [[ "$running" == Running\ * && "$running" != "Running $(target_commit)" ]]; then
    log "이전 커밋의 반영이 걸려 있어 끝낸다(${running#Running })"
    kubectl --namespace argocd patch application root --type merge \
      --patch '{"status": {"operationState": {"phase": "Terminating"}}}' >/dev/null
  fi
}

apply_root() {
  log "루트 Application을 적용한다($REVISION)"
  end_stale_sync
  helm upgrade --install root argocd/root --namespace argocd \
    --set "revision=$REVISION" --set "streamingJobs.enabled=$STREAMING_JOBS" \
    --set "cdc.connectorState=$CDC_CONNECTOR_STATE" >/dev/null
}

applications() {
  kubectl --namespace argocd get applications \
    --output jsonpath='{range .items[*]}{.metadata.name} {.status.sync.status} {.status.health.status} {.status.sync.revision}{.status.sync.revisions}{"\n"}{end}' \
    2>/dev/null || true
}

# Application($1, 빈 값이면 전체)이 따라가는 대상의 최신 커밋으로 준비됐는지 본다.
# 브랜치는 기다리는 동안에도 움직일 수 있어 볼 때마다 원격의 커밋을 다시 구한다(INFRA-R2).
ready_at_target() {
  local commit listed
  commit="$(target_commit)"
  [[ -n "$commit" ]] || return 1
  listed="$(applications)"
  if [[ -n "$1" ]]; then
    grep -q "^$1 Synced Healthy .*$commit" <<<"$listed"
    return
  fi
  # 루트가 준비됐다는 것은 자식 Application이 모두 만들어지고 준비됐다는 뜻이다.
  # 대상 커밋을 반영한 상태만 친다. 떠 있는 클러스터에서 다시 실행하면 이전 커밋의
  # Synced, Healthy가 남아 있어, 커밋을 보지 않으면 반영되기 전에 끝난다(INFRA-R3).
  grep -q "^root Synced Healthy .*$commit" <<<"$listed" &&
    ! grep -qv " Synced Healthy .*$commit" <<<"$listed"
}

all_ready() {
  ready_at_target ""
}

registry_ready() {
  # 저장소에 프로젝트와 계정까지 만들어져야 이미지를 올릴 수 있다.
  ready_at_target registry-setup
}

schema_registry_ready() {
  ready_at_target schema-registry
}

namespaces_exist() {
  kubectl get namespace kafka storage catalog flink clickhouse registry monitoring commerce >/dev/null 2>&1
}

read_secret() {
  kubectl --namespace "$1" get secret "$2" --output "jsonpath={.data.$3}" | base64 --decode
}

write_ca_files() {
  mkdir -p "$LOCAL_DIR/ca"
  read_secret kafka tidelake-cluster-ca-cert 'ca\.crt' >"$LOCAL_DIR/ca/kafka-ca.crt"
  read_secret cert-manager local-root-ca 'tls\.crt' >"$LOCAL_DIR/ca/local-ca.crt"
}

write_connection_info() {
  log "접속 정보를 $CONNECTION_FILE 과 $LOCAL_DIR/ca 에 쓴다"
  write_ca_files
  umask 077
  {
    echo "KUBECONFIG=$KUBECONFIG"
    echo "KAFKA_BOOTSTRAP_SERVERS=localhost:9094"
    echo "KAFKA_CA_FILE=$LOCAL_DIR/ca/kafka-ca.crt"
    echo "KAFKA_LOADGEN_PASSWORD=$(read_secret kafka loadgen password)"
    echo "KAFKA_STREAMING_PASSWORD=$(read_secret kafka streaming password)"
    echo "KAFKA_E2E_PASSWORD=$(read_secret kafka e2e password)"
    # 결함 주입 계정(CDCOPS-R3, R4). loadgen의 commerce.faults가 CDC 토픽에 쓸 때 쓴다.
    echo "CDC_FAULT_KAFKA_USER=cdc-fault"
    echo "CDC_FAULT_KAFKA_PASSWORD=$(read_secret kafka cdc-fault password)"
    echo "LOCAL_CA_FILE=$LOCAL_DIR/ca/local-ca.crt"
    echo "SCHEMA_REGISTRY_URL=https://localhost:8081"
    echo "SCHEMA_REGISTRY_USER=admin"
    echo "SCHEMA_REGISTRY_PASSWORD=$(read_secret kafka schema-registry-auth admin-password)"
    echo "SCHEMA_REGISTRY_LOADGEN_PASSWORD=$(read_secret kafka schema-registry-auth loadgen-password)"
    echo "S3_ENDPOINT=https://localhost:8333"
    echo "S3_ACCESS_KEY=$(read_secret storage seaweedfs-s3-config admin-access-key)"
    echo "S3_SECRET_KEY=$(read_secret storage seaweedfs-s3-config admin-secret-key)"
    echo "S3_STREAMING_ACCESS_KEY=$(read_secret storage seaweedfs-s3-config streaming-access-key)"
    echo "S3_STREAMING_SECRET_KEY=$(read_secret storage seaweedfs-s3-config streaming-secret-key)"
    echo "S3_E2E_ACCESS_KEY=$(read_secret storage seaweedfs-s3-config e2e-access-key)"
    echo "S3_E2E_SECRET_KEY=$(read_secret storage seaweedfs-s3-config e2e-secret-key)"
    # 배치 잡(BATCH-R18). 호스트의 Spark가 lakehouse를 읽고 쓰고 지운다.
    echo "S3_BATCH_ACCESS_KEY=$(read_secret storage seaweedfs-s3-config batch-access-key)"
    echo "S3_BATCH_SECRET_KEY=$(read_secret storage seaweedfs-s3-config batch-secret-key)"
    echo "CATALOG_URI=https://localhost:8181/api/catalog"
    echo "CATALOG_WAREHOUSE=lakehouse"
    echo "CATALOG_STREAMING_CLIENT_ID=$(read_secret catalog polaris-principal-streaming client-id)"
    echo "CATALOG_STREAMING_CLIENT_SECRET=$(read_secret catalog polaris-principal-streaming client-secret)"
    echo "CATALOG_E2E_CLIENT_ID=$(read_secret catalog polaris-principal-e2e client-id)"
    echo "CATALOG_E2E_CLIENT_SECRET=$(read_secret catalog polaris-principal-e2e client-secret)"
    echo "CATALOG_BATCH_CLIENT_ID=$(read_secret catalog polaris-principal-batch client-id)"
    echo "CATALOG_BATCH_CLIENT_SECRET=$(read_secret catalog polaris-principal-batch client-secret)"
    echo "CLICKHOUSE_URL=https://localhost:8443"
    echo "CLICKHOUSE_STREAMING_PASSWORD=$(read_secret clickhouse clickhouse-users streaming-password)"
    echo "CLICKHOUSE_E2E_PASSWORD=$(read_secret clickhouse clickhouse-users e2e-password)"
    echo "ARGOCD_URL=https://localhost:8445"
    echo "ARGOCD_ADMIN_PASSWORD=$(read_secret argocd argocd-initial-admin-secret password)"
    echo "COMMERCE_DB_HOST=localhost"
    echo "COMMERCE_DB_PORT=5433"
    echo "COMMERCE_DB_NAME=commerce"
    echo "COMMERCE_DB_LOADGEN_PASSWORD=$(read_secret commerce commerce-db-loadgen password)"
    echo "COMMERCE_DB_DEBEZIUM_PASSWORD=$(read_secret commerce commerce-db-debezium password)"
    echo "COMMERCE_DB_E2E_PASSWORD=$(read_secret commerce commerce-db-e2e password)"
    echo "COMMERCE_DB_MIGRATOR_USER=migrator"
    echo "COMMERCE_DB_MIGRATOR_PASSWORD=$(read_secret commerce commerce-db-migrator password)"
    echo "GRAFANA_URL=https://localhost:8446"
    echo "GRAFANA_ADMIN_PASSWORD=$(read_secret monitoring grafana-admin password)"
    echo "IMAGE_REGISTRY_URL=https://localhost:8444"
    echo "IMAGE_REGISTRY_ADMIN_PASSWORD=$(read_secret registry harbor-secrets HARBOR_ADMIN_PASSWORD)"
    # 로봇 계정의 이름에는 $가 있다. 셸이 변수로 풀지 않게 작은따옴표로 감싼다.
    echo "IMAGE_REGISTRY_PUSH_USER='$(read_secret registry harbor-robot-push username)'"
    echo "IMAGE_REGISTRY_PUSH_PASSWORD=$(read_secret registry harbor-robot-push secret)"
    echo "IMAGE_REGISTRY_PULL_USER='$(read_secret registry harbor-robot-pull username)'"
    echo "IMAGE_REGISTRY_PULL_PASSWORD=$(read_secret registry harbor-robot-pull secret)"
  } >"$CONNECTION_FILE"
}

require_pushed_revision
fetch_declared
ensure_cluster
sync_user_kubeconfig
install_argocd
apply_root
DEADLINE=$(($(date +%s) + UP_TIMEOUT))
# 네임스페이스는 Argo CD가 만든다. 생긴 뒤에 그 안에 로컬 Secret을 넣는다.
wait_for "네임스페이스 kafka, storage, catalog, flink, clickhouse, registry, monitoring, commerce" namespaces_exist
"$REPO_ROOT/scripts/secrets.sh"
# 생산자는 스키마를 등록하지 않으므로 띄울 때 계약의 스키마를 넣어 둔다(INGEST-R7).
# bronze 잡이 격리 토픽의 스키마를 읽으므로 잡을 기다리기 전에 넣는다(INFRA-R23).
wait_for "스키마 레지스트리" schema_registry_ready
write_ca_files
CONTRACTS_LOCK="$DECLARED_DIR/contracts.lock" "$REPO_ROOT/scripts/register-schemas.sh"
# 새 클러스터의 저장소는 비어 있다. 잡이 뜨기 전에 고정한 커밋의 이미지를 채운다(INFRA-R23).
# 잡 셋을 빼고 띄울 때는 그 이미지를 받을 잡이 없으므로 채우지 않는다.
if [[ "$STREAMING_JOBS" == true ]]; then
  wait_for "이미지 저장소와 그 계정" registry_ready
  IMAGES_FILE="$DECLARED_DIR/images.yaml" CONNECT_IMAGE_DIR="$DECLARED_DIR/connect-image" \
    "$REPO_ROOT/scripts/images.sh"
fi
wait_steadily "Application 전체가 Synced, Healthy" all_ready
write_connection_info
log "준비 완료"
