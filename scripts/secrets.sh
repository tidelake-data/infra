#!/usr/bin/env bash
# 로컬 전용 Secret을 임의 값으로 만든다(INFRA-R14). 이미 있으면 건드리지 않는다(INFRA-R3).
# 값은 git에 없고 클러스터 안에만 있다. Kafka 사용자의 비밀번호는 Strimzi가 따로 만든다.
set -euo pipefail

# shellcheck source=scripts/cluster.sh
source "$(dirname "$0")/cluster.sh"

random() {
  openssl rand -hex "$1"
}

# Secret을 만드는 함수를 실행하고 결과를 알린다. 이미 있는 것은 성공으로 친다.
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
  local password
  password="$(random 24)"
  # password.properties는 스키마 레지스트리가 읽는 계정 파일이다(이름: 비밀번호,역할).
  kubectl create secret generic schema-registry-auth --namespace kafka \
    --from-literal=username=admin \
    --from-literal=password="$password" \
    --from-literal=password.properties="admin: $password,admin"
}

seaweedfs_s3_config() {
  local admin_access admin_secret reader_access reader_secret config
  admin_access="$(random 10)"
  admin_secret="$(random 24)"
  reader_access="$(random 10)"
  reader_secret="$(random 24)"
  config="$(
    cat <<JSON
{"identities":[
  {"name":"admin","credentials":[{"accessKey":"$admin_access","secretKey":"$admin_secret"}],"actions":["Admin","Read","Write","List","Tagging"]},
  {"name":"readonly","credentials":[{"accessKey":"$reader_access","secretKey":"$reader_secret"}],"actions":["Read","List"]}
]}
JSON
  )"
  kubectl create secret generic seaweedfs-s3-config --namespace storage \
    --from-literal=seaweedfs_s3_config="$config" \
    --from-literal=admin-access-key="$admin_access" \
    --from-literal=admin-secret-key="$admin_secret" \
    --from-literal=readonly-access-key="$reader_access" \
    --from-literal=readonly-secret-key="$reader_secret"
}

report "kafka/schema-registry-auth" schema_registry_auth
report "storage/seaweedfs-s3-config" seaweedfs_s3_config
