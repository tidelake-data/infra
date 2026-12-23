#!/usr/bin/env bash
# contracts.lock이 가리키는 커밋의 스키마를 로컬 스키마 레지스트리에 등록한다(INGEST-R7).
# 등록 도구도 그 커밋의 것을 쓴다. 다시 실행해도 버전이 늘지 않는다.
#
# 환경변수:
#   CONTRACTS_DIR  contracts 레포의 위치. 기본은 옆 폴더(../contracts)
#   CONTRACTS_LOCK  맞출 버전이 적힌 파일. 기본은 contracts.lock. up.sh는 따라가는 커밋의 것을 넘긴다
set -euo pipefail

# shellcheck source=scripts/cluster.sh
source "$(dirname "$0")/cluster.sh"
cd "$REPO_ROOT"

CONTRACTS_DIR="${CONTRACTS_DIR:-$REPO_ROOT/../contracts}"
CONTRACTS_LOCK="${CONTRACTS_LOCK:-contracts.lock}"
commit="$(awk -F'"' '$1 ~ /^commit *= *$/ {print $2}' "$CONTRACTS_LOCK")"

read_value() {
  kubectl --namespace "$1" get secret "$2" --output "jsonpath={.data.$3}" | base64 --decode
}

snapshot="$(mktemp -d)"
trap 'rm -rf "$snapshot"' EXIT
if ! git -C "$CONTRACTS_DIR" cat-file -e "$commit^{commit}" 2>/dev/null; then
  log "contracts 레포($CONTRACTS_DIR)에 커밋 $commit 이 없다. 최신으로 받은 뒤 다시 실행한다."
  exit 1
fi
git -C "$CONTRACTS_DIR" archive "$commit" | tar -x -C "$snapshot"

log "contracts $commit 의 스키마를 등록한다"
SCHEMA_REGISTRY_URL="https://localhost:8081" \
  SCHEMA_REGISTRY_USER="contracts" \
  SCHEMA_REGISTRY_PASSWORD="$(read_value kafka schema-registry-auth contracts-password)" \
  SCHEMA_REGISTRY_CA_FILE="$LOCAL_DIR/ca/local-ca.crt" \
  python3 "$snapshot/tools/register_schemas.py"
