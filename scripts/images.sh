#!/usr/bin/env bash
# images.yaml이 고정한 커밋의 잡 이미지를 클러스터의 저장소에 채운다(INFRA-R23).
#
# 클러스터를 새로 만들면 저장소가 비어 있다. 고정한 커밋의 이미지가 없으면 옆 폴더의 streaming에서
# 그 커밋을 꺼내 jar와 이미지를 만들어 올린다. 이미 있으면 아무것도 하지 않는다(INFRA-R3).
# up.sh가 저장소와 계정이 준비된 뒤에 부른다. 클러스터에 선언을 적용하지 않는다(INFRA-R10).
#
# 환경변수:
#   STREAMING_DIR  streaming 레포의 위치. 기본은 이 레포의 옆 폴더
#   CONTRACTS_DIR  streaming의 빌드가 읽는 contracts 레포의 위치. 기본은 이 레포의 옆 폴더
#   IMAGES_FILE    고정한 커밋이 적힌 파일. 기본은 environments/local/images.yaml
#   DOCKER_CERTS_DIR  Docker가 저장소별 CA를 읽는 폴더(Linux는 /etc/docker/certs.d). 주면 올리기 전에
#                     저장소의 CA를 그 안에 둔다. Linux의 Docker는 로컬 CA를 모르면 올리지 못한다.
#                     기본은 비어 있고 Docker의 설정을 건드리지 않는다
set -euo pipefail

# shellcheck source=scripts/cluster.sh
source "$(dirname "$0")/cluster.sh"

REGISTRY="localhost:8444"
REPOSITORY="tidelake/streaming"
STREAMING_DIR="${STREAMING_DIR:-$REPO_ROOT/../streaming}"
export CONTRACTS_DIR="${CONTRACTS_DIR:-$REPO_ROOT/../contracts}"
IMAGES_FILE="${IMAGES_FILE:-$REPO_ROOT/environments/local/images.yaml}"
DOCKER_CERTS_DIR="${DOCKER_CERTS_DIR:-}"
MANIFEST_TYPES="application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json, application/vnd.docker.distribution.manifest.list.v2+json"

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT
umask 077

read_secret() {
  kubectl --namespace "$1" get secret "$2" --output "jsonpath={.data.$3}" | base64 --decode
}

fail() {
  log "$*"
  exit 1
}

# 올리는 계정으로 저장소에 묻는다. 있으면 200, 없으면 404다.
manifest_status() {
  local token
  # 계정 이름과 비밀값을 명령 인자가 아니라 설정 파일로 넘긴다.
  printf 'user = "%s:%s"\n' "$(cat "$WORK_DIR/username")" "$(cat "$WORK_DIR/secret")" >"$WORK_DIR/curl-auth"
  token="$(curl --fail --silent --show-error --cacert "$WORK_DIR/ca.crt" --config "$WORK_DIR/curl-auth" \
    "https://$REGISTRY/service/token?service=harbor-registry&scope=repository:$REPOSITORY:pull" |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["token"])')"
  printf 'header = "Authorization: Bearer %s"\n' "$token" >"$WORK_DIR/curl-token"
  curl --silent --show-error --output /dev/null --write-out '%{http_code}' \
    --cacert "$WORK_DIR/ca.crt" --config "$WORK_DIR/curl-token" --header "Accept: $MANIFEST_TYPES" \
    "https://$REGISTRY/v2/$REPOSITORY/manifests/$1"
}

# 단계마다 실패를 돌려준다. 조건문 안에서 부르면 셸이 실패에서 멈추지 않기 때문이다.
build_and_push() {
  local commit="$1" image="$2" source="$WORK_DIR/source"
  if ! git -C "$STREAMING_DIR" cat-file -e "$commit^{commit}" 2>/dev/null; then
    log "streaming($STREAMING_DIR)에 커밋 $commit 이 없어 받아 온다"
    git -C "$STREAMING_DIR" fetch --quiet origin || return 1
  fi
  mkdir -p "$source" || return 1
  # 작업 중인 폴더를 건드리지 않게 그 커밋의 내용만 임시 폴더로 꺼낸다.
  git -C "$STREAMING_DIR" archive "$commit" | tar -x -C "$source" || return 1
  if [[ -n "$DOCKER_CERTS_DIR" ]]; then
    mkdir -p "$DOCKER_CERTS_DIR/$REGISTRY" || return 1
    # 인증서는 비밀값이 아니다. Docker 데몬(다른 사용자)이 읽을 수 있어야 한다.
    install -m 0644 "$WORK_DIR/ca.crt" "$DOCKER_CERTS_DIR/$REGISTRY/ca.crt" || return 1
  fi
  docker login "$REGISTRY" --username "$(cat "$WORK_DIR/username")" --password-stdin \
    <"$WORK_DIR/secret" >/dev/null || return 1
  log "jar를 빌드한다($commit)"
  (cd "$source" && ./gradlew --no-daemon --no-watch-fs --quiet shadowJar) || return 1
  log "이미지를 빌드하고 올린다($image)"
  docker build --quiet --tag "$image" "$source" >/dev/null || return 1
  docker push --quiet "$image" >/dev/null || return 1
}

commit="$(awk '$1 == "streaming:" {print $2}' "$IMAGES_FILE")"
[[ "$commit" =~ ^[0-9a-f]{40}$ ]] || fail "$IMAGES_FILE 의 streaming이 40자 커밋 해시가 아니다: '$commit'"
image="$REGISTRY/$REPOSITORY:$commit"

read_secret registry harbor-robot-push username >"$WORK_DIR/username"
read_secret registry harbor-robot-push secret >"$WORK_DIR/secret"
read_secret registry harbor-tls 'ca\.crt' >"$WORK_DIR/ca.crt"

status="$(manifest_status "$commit")" || fail "저장소에 묻지 못했다: $image"
case "$status" in
  200)
    log "$image: 이미 있다"
    ;;
  404)
    # 어느 단계에서 실패하든 어느 이미지인지 알린다.
    build_and_push "$commit" "$image" || fail "이미지를 올리지 못했다: $image"
    log "$image: 올렸다"
    ;;
  *)
    fail "저장소가 $status 로 답했다. 이미지를 확인하지 못했다: $image"
    ;;
esac
