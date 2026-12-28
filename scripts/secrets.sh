#!/usr/bin/env bash
# 로컬 전용 Secret을 임의 값으로 만든다(INFRA-R14). 이미 있으면 건드리지 않는다(INFRA-R3).
# 값은 git에 없고 클러스터 안에만 있다. Kafka 사용자의 비밀번호는 Strimzi가 따로 만든다.
#
# 서비스마다 계정을 따로 둔다. 전체 목록을 담은 Secret은 서버만 읽고,
# 각 서비스는 자기 네임스페이스의 자기 Secret만 읽는다(INFRA-R17).
set -euo pipefail

# shellcheck source=scripts/cluster.sh
source "$(dirname "$0")/cluster.sh"

# 스키마 레지스트리 계정. 커뮤니티 판은 역할별 권한이 없어 인증만 가린다.
REGISTRY_USERS=(admin contracts loadgen streaming connect)

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT
umask 077

random() {
  openssl rand -hex "$1"
}

exists() {
  kubectl --namespace "$1" get secret "$2" >/dev/null 2>&1
}

# Secret을 만드는 명령을 실행하고 결과를 알린다. 이미 있는 것은 성공으로 친다.
report() {
  local name="$1" output status
  shift
  set +e
  output="$("$@" 2>&1)"
  status=$?
  set -e
  if ((status == 0)); then
    log "$name: 만들었다"
  elif grep -qi "already exists" <<<"$output"; then
    log "$name: 이미 있다"
  else
    log "$name: 실패"
    printf '%s\n' "$output" >&2
    return 1
  fi
}

schema_registry_auth() {
  # 서버용 Secret이 있으면 계정이 이미 정해진 것이다. 다시 만들면 서비스의 Secret과 어긋난다.
  if exists kafka schema-registry-auth; then
    log "kafka/schema-registry-auth: 이미 있다"
    return
  fi
  local user password args=()
  : >"$WORK_DIR/password.properties"
  for user in "${REGISTRY_USERS[@]}"; do
    password="$(random 24)"
    # password.properties는 스키마 레지스트리가 읽는 계정 파일이다(이름: 비밀번호,역할).
    printf '%s: %s,service\n' "$user" "$password" >>"$WORK_DIR/password.properties"
    printf '%s' "$password" >"$WORK_DIR/registry-$user"
    args+=("--from-file=$user-password=$WORK_DIR/registry-$user")
  done
  report "kafka/schema-registry-auth" \
    kubectl create secret generic schema-registry-auth --namespace kafka \
    "--from-file=password.properties=$WORK_DIR/password.properties" "${args[@]}"
  # 클러스터 안에서 레지스트리에 붙는 서비스의 Secret
  report "flink/schema-registry-streaming" \
    kubectl create secret generic schema-registry-streaming --namespace flink \
    --from-literal=username=streaming \
    "--from-file=password=$WORK_DIR/registry-streaming"
}

seaweedfs_s3_config() {
  if exists storage seaweedfs-s3-config; then
    log "storage/seaweedfs-s3-config: 이미 있다"
    warn_missing_s3_identities
    return
  fi
  local name namespace args=()
  python3 "$REPO_ROOT/scripts/s3_config.py" "$REPO_ROOT/platform/seaweedfs/identities.json" "$WORK_DIR"
  for file in "$WORK_DIR"/*.access-key; do
    name="$(basename "$file" .access-key)"
    args+=("--from-file=$name-access-key=$file" "--from-file=$name-secret-key=$WORK_DIR/$name.secret-key")
    # 마지막 줄에 줄바꿈이 없어도 읽는다.
    while IFS= read -r namespace || [[ -n "$namespace" ]]; do
      [[ -z "$namespace" ]] && continue
      report "$namespace/s3-credentials-$name" \
        kubectl create secret generic "s3-credentials-$name" --namespace "$namespace" \
        "--from-file=access-key=$file" "--from-file=secret-key=$WORK_DIR/$name.secret-key"
    done <"$WORK_DIR/$name.namespaces"
  done
  report "storage/seaweedfs-s3-config" \
    kubectl create secret generic seaweedfs-s3-config --namespace storage \
    "--from-file=seaweedfs_s3_config=$WORK_DIR/seaweedfs_s3_config" "${args[@]}"
}

# S3 설정은 신원 전체를 한 문서로 담고, 이 스크립트는 Secret을 새로 만들기만 한다(INFRA-R10).
# 그래서 떠 있는 클러스터에는 선언에 더한 신원(예: batch)이 들어가지 않는다. 조용히 넘어가지 않고 알린다.
warn_missing_s3_identities() {
  local name
  while IFS= read -r name; do
    if [[ -z "$(kubectl --namespace storage get secret seaweedfs-s3-config --output "jsonpath={.data.$name-access-key}")" ]]; then
      log "경고: storage/seaweedfs-s3-config에 선언한 신원 $name 의 키가 없다." \
        "이 신원으로는 S3에 붙지 못한다. ./scripts/down.sh 뒤 ./scripts/up.sh로 다시 만든다(데이터도 지워진다)."
    fi
  done < <(python3 -c 'import json, sys; print("\n".join(e["name"] for e in json.load(open(sys.argv[1]))))' \
    "$REPO_ROOT/platform/seaweedfs/identities.json")
}

# 카탈로그(Polaris)의 계정. 서버가 만든 값 대신 여기서 만든 값을 초기 설정 Job이 넣는다.
# 이름은 environments/local/catalog-setup.values.yaml의 principals와 같아야 한다.
CATALOG_PRINCIPALS=(streaming e2e batch)

client_secret() {
  # 인자: 네임스페이스, Secret 이름, client-id 파일, client-secret 파일
  report "$1/$2" kubectl create secret generic "$2" --namespace "$1" \
    "--from-file=client-id=$3" "--from-file=client-secret=$4"
}

polaris_principals() {
  # 계정마다 따로 판정한다. 계정이 더해져도 떠 있는 클러스터에 그 계정의 Secret만 생긴다.
  # 초기 설정 Job이 이 Secret을 마운트하므로, 없으면 값이 바뀌어 다시 도는 Job이 뜨지 못한다.
  # 이미 있는 Secret은 다시 만들지 않는다. 스트리밍 잡의 사본(flink)과 어긋나기 때문이다.
  local name
  for name in "${CATALOG_PRINCIPALS[@]}"; do
    if exists catalog "polaris-principal-$name"; then
      log "catalog/polaris-principal-$name: 이미 있다"
      continue
    fi
    printf '%s' "$(random 8)" >"$WORK_DIR/polaris-$name.id"
    printf '%s' "$(random 24)" >"$WORK_DIR/polaris-$name.secret"
    client_secret catalog "polaris-principal-$name" "$WORK_DIR/polaris-$name.id" "$WORK_DIR/polaris-$name.secret"
  done
}

polaris_streaming_copy() {
  # 스트리밍 잡이 자기 네임스페이스에서 읽는 사본. 원본(catalog)과 같은 값을 쓴다.
  if exists flink polaris-principal-streaming; then
    log "flink/polaris-principal-streaming: 이미 있다"
    return
  fi
  local key
  for key in client-id client-secret; do
    kubectl --namespace catalog get secret polaris-principal-streaming --output "jsonpath={.data.$key}" |
      base64 --decode >"$WORK_DIR/polaris-streaming-copy.$key"
  done
  client_secret flink polaris-principal-streaming \
    "$WORK_DIR/polaris-streaming-copy.client-id" "$WORK_DIR/polaris-streaming-copy.client-secret"
}

polaris_credentials() {
  polaris_principals
  polaris_streaming_copy
  if exists catalog polaris-root; then
    log "catalog/polaris-root: 이미 있다"
    return
  fi
  # 토큰 서명 키. Polaris가 재시작해도 발급한 토큰이 유효하게 고정해 둔다.
  openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "$WORK_DIR/private.pem" 2>/dev/null
  openssl pkey -in "$WORK_DIR/private.pem" -pubout -out "$WORK_DIR/public.pem" 2>/dev/null
  report "catalog/polaris-token-broker" \
    kubectl create secret generic polaris-token-broker --namespace catalog \
    "--from-file=private.pem=$WORK_DIR/private.pem" "--from-file=public.pem=$WORK_DIR/public.pem"
  printf '%s' "$(random 8)" >"$WORK_DIR/polaris-root.id"
  printf '%s' "$(random 24)" >"$WORK_DIR/polaris-root.secret"
  # 루트 계정을 마지막에 만든다. 이것이 있으면 위가 모두 끝난 것이다.
  client_secret catalog polaris-root "$WORK_DIR/polaris-root.id" "$WORK_DIR/polaris-root.secret"
}

flink_webhook_keystore() {
  # Flink 오퍼레이터의 웹훅 인증서를 담는 키스토어의 비밀번호
  if exists flink flink-webhook-keystore; then
    log "flink/flink-webhook-keystore: 이미 있다"
    return
  fi
  printf '%s' "$(random 16)" >"$WORK_DIR/webhook-keystore"
  report "flink/flink-webhook-keystore" \
    kubectl create secret generic flink-webhook-keystore --namespace flink \
    "--from-file=password=$WORK_DIR/webhook-keystore"
}

kafka_user_streaming() {
  # 스트리밍 잡의 Kafka 비밀번호. 잡(flink)과 KafkaUser(kafka)가 같은 값을 읽도록 두 곳에 만든다.
  if exists kafka kafka-user-streaming; then
    log "kafka/kafka-user-streaming: 이미 있다"
    return
  fi
  local namespace
  printf '%s' "$(random 24)" >"$WORK_DIR/kafka-streaming"
  for namespace in flink kafka; do
    report "$namespace/kafka-user-streaming" \
      kubectl create secret generic kafka-user-streaming --namespace "$namespace" \
      "--from-file=password=$WORK_DIR/kafka-streaming"
  done
}

# ClickHouse의 서비스 계정. 서버에는 비밀번호의 해시만 넘긴다(platform/clickhouse/installation.yaml).
CLICKHOUSE_USERS=(streaming e2e)

clickhouse_credentials() {
  # 오퍼레이터 계정을 마지막에 만든다. 이것이 있으면 아래가 모두 끝난 것이다.
  if exists clickhouse clickhouse-operator; then
    log "clickhouse/clickhouse-operator: 이미 있다"
    return
  fi
  local name args=()
  for name in "${CLICKHOUSE_USERS[@]}"; do
    printf '%s' "$(random 24)" >"$WORK_DIR/clickhouse-$name"
    openssl dgst -sha256 -r "$WORK_DIR/clickhouse-$name" | cut -d' ' -f1 | tr -d '\n' >"$WORK_DIR/clickhouse-$name.sha256"
    args+=("--from-file=$name-password=$WORK_DIR/clickhouse-$name"
      "--from-file=$name-password-sha256=$WORK_DIR/clickhouse-$name.sha256")
  done
  report "clickhouse/clickhouse-users" \
    kubectl create secret generic clickhouse-users --namespace clickhouse "${args[@]}"
  # 스트리밍 잡이 자기 네임스페이스에서 읽는 사본
  report "flink/clickhouse-streaming" \
    kubectl create secret generic clickhouse-streaming --namespace flink \
    --from-literal=username=streaming \
    "--from-file=password=$WORK_DIR/clickhouse-streaming"
  # 오퍼레이터가 ClickHouse에 붙을 때 쓰는 계정. 오퍼레이터가 서버에 넣는다.
  printf '%s' "$(random 24)" >"$WORK_DIR/clickhouse-operator"
  report "clickhouse/clickhouse-operator" \
    kubectl create secret generic clickhouse-operator --namespace clickhouse \
    --from-literal=username=clickhouse_operator \
    "--from-file=password=$WORK_DIR/clickhouse-operator"
}

# 이미지 저장소(Harbor). 차트의 기본값에 적힌 비밀값을 모두 여기서 만든 값으로 바꾼다.
# 키 이름은 차트가 정한 것이다(environments/local/harbor.values.yaml).
harbor_secrets() {
  if exists registry harbor-secrets; then
    log "registry/harbor-secrets: 이미 있다"
    return
  fi
  if ! command -v htpasswd >/dev/null; then
    log "htpasswd가 없다. 저장소 내부 계정의 bcrypt 해시를 만드는 데 쓴다(apache2-utils)."
    return 1
  fi
  # Harbor의 비밀번호 규칙(대문자, 소문자, 숫자)을 채우는 머리말을 붙인다.
  printf 'Aa1%s' "$(random 24)" >"$WORK_DIR/harbor-admin"
  # 저장소(registry)가 core의 요청을 인증하는 내부 계정. 서버에는 해시만 넘긴다.
  printf '%s' "$(random 24)" >"$WORK_DIR/harbor-registry"
  htpasswd -niB harbor_registry_user <"$WORK_DIR/harbor-registry" | tr -d '\n' >"$WORK_DIR/harbor-registry.htpasswd"
  # 암호화 키와 구성 요소 사이의 비밀값은 16자, CSRF 키는 32자여야 한다.
  report "registry/harbor-secrets" \
    kubectl create secret generic harbor-secrets --namespace registry \
    "--from-file=HARBOR_ADMIN_PASSWORD=$WORK_DIR/harbor-admin" \
    "--from-literal=secretKey=$(random 8)" \
    "--from-literal=secret=$(random 8)" \
    "--from-literal=CSRF_KEY=$(random 16)" \
    "--from-literal=JOBSERVICE_SECRET=$(random 8)" \
    "--from-literal=REGISTRY_HTTP_SECRET=$(random 8)" \
    "--from-file=REGISTRY_PASSWD=$WORK_DIR/harbor-registry" \
    "--from-file=REGISTRY_HTPASSWD=$WORK_DIR/harbor-registry.htpasswd"
}

# 이미지 저장소의 로봇 계정(INFRA-R22). Harbor가 만든 값 대신 여기서 만든 값을 초기 설정 Job이 넣는다.
# 로그인 이름은 Harbor가 붙이는 형식(robot$<프로젝트>+<이름>)이다. 다르면 Job이 실패한다.
# 프로젝트와 계정 이름은 environments/local/registry-setup.values.yaml과 같아야 한다.
HARBOR_PROJECT="tidelake"
HARBOR_ROBOTS=(push pull)
REGISTRY_ADDRESS="localhost:8444"

harbor_robots() {
  # 받는 계정의 사본을 마지막에 만든다. 이것이 있으면 아래가 모두 끝난 것이다.
  if exists flink registry-pull; then
    log "flink/registry-pull: 이미 있다"
    return
  fi
  local name auth namespace
  for name in "${HARBOR_ROBOTS[@]}"; do
    printf 'robot$%s+%s' "$HARBOR_PROJECT" "$name" >"$WORK_DIR/robot-$name.username"
    printf 'Aa1%s' "$(random 24)" >"$WORK_DIR/robot-$name.secret"
    report "registry/harbor-robot-$name" \
      kubectl create secret generic "harbor-robot-$name" --namespace registry \
      "--from-file=username=$WORK_DIR/robot-$name.username" \
      "--from-file=secret=$WORK_DIR/robot-$name.secret"
  done
  # 노드가 잡과 Connect의 이미지를 받을 때 쓰는 사본(imagePullSecrets). 받는 계정만 넣는다.
  auth="$(cat "$WORK_DIR/robot-pull.username" <(printf ':') "$WORK_DIR/robot-pull.secret" | base64 | tr -d '\n')"
  printf '{"auths":{"%s":{"auth":"%s"}}}' "$REGISTRY_ADDRESS" "$auth" >"$WORK_DIR/registry-pull.json"
  # flink의 것을 마지막에 만든다. 위의 검사가 이것으로 끝났는지를 본다.
  for namespace in kafka flink; do
    report "$namespace/registry-pull" \
      kubectl create secret generic registry-pull --namespace "$namespace" \
      --type=kubernetes.io/dockerconfigjson \
      "--from-file=.dockerconfigjson=$WORK_DIR/registry-pull.json"
  done
}

grafana_admin() {
  # 지표 조회 화면(Grafana)의 관리자 계정. 차트의 기본 비밀번호를 쓰지 않는다.
  if exists monitoring grafana-admin; then
    log "monitoring/grafana-admin: 이미 있다"
    return
  fi
  printf '%s' "$(random 24)" >"$WORK_DIR/grafana-admin"
  report "monitoring/grafana-admin" \
    kubectl create secret generic grafana-admin --namespace monitoring \
    --from-literal=username=admin \
    "--from-file=password=$WORK_DIR/grafana-admin"
}

# 원천 DB의 계정(CDC-R2). 오퍼레이터가 이 Secret의 비밀번호를 역할에 넣는다.
COMMERCE_DB_ROLES=(loadgen debezium e2e migrator)

commerce_db_roles() {
  # 계정마다 따로 판정한다. 계정이 더해져도 떠 있는 클러스터에 그 계정의 Secret만 생긴다.
  # 이미 있는 Secret은 다시 만들지 않는다. 바꾸면 오퍼레이터가 넣은 비밀번호와 어긋난다.
  local role
  for role in "${COMMERCE_DB_ROLES[@]}"; do
    if exists commerce "commerce-db-$role"; then
      log "commerce/commerce-db-$role: 이미 있다"
      continue
    fi
    printf '%s' "$(random 24)" >"$WORK_DIR/commerce-db-$role"
    # 오퍼레이터가 받는 형식이다. username이 역할 이름과 같아야 한다.
    report "commerce/commerce-db-$role" \
      kubectl create secret generic "commerce-db-$role" --namespace commerce \
      --type=kubernetes.io/basic-auth \
      "--from-literal=username=$role" \
      "--from-file=password=$WORK_DIR/commerce-db-$role"
  done
  # 변경 수집 커넥터(Kafka Connect)가 자기 네임스페이스에서 읽는 사본. 원본과 같은 값을 쓴다.
  if exists kafka commerce-db-debezium; then
    log "kafka/commerce-db-debezium: 이미 있다"
    return
  fi
  kubectl --namespace commerce get secret commerce-db-debezium --output 'jsonpath={.data.password}' |
    base64 --decode >"$WORK_DIR/commerce-db-debezium-copy"
  report "kafka/commerce-db-debezium" \
    kubectl create secret generic commerce-db-debezium --namespace kafka \
    --from-literal=username=debezium \
    "--from-file=password=$WORK_DIR/commerce-db-debezium-copy"
}

schema_registry_auth
commerce_db_roles
seaweedfs_s3_config
polaris_credentials
flink_webhook_keystore
kafka_user_streaming
clickhouse_credentials
harbor_secrets
harbor_robots
grafana_admin
