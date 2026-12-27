#!/usr/bin/env bash
# images.yaml이 고정한 잡 이미지와 Connect 이미지를 클러스터의 저장소에 채운다(INFRA-R23, CDC-R4).
#
# 클러스터를 새로 만들면 저장소가 비어 있다. 고정한 커밋의 이미지가 없으면 옆 폴더의 streaming에서
# 그 커밋을 꺼내 jar와 이미지를 만들어 올린다. 이미 있으면 아무것도 하지 않는다(INFRA-R3).
# up.sh가 저장소와 계정이 준비된 뒤에 부른다. 클러스터에 선언을 적용하지 않는다(INFRA-R10).
#
# 환경변수:
#   STREAMING_DIR  streaming 레포의 위치. 기본은 이 레포의 옆 폴더
#   CONTRACTS_DIR  streaming의 빌드가 읽는 contracts 레포의 위치. 기본은 이 레포의 옆 폴더
#   IMAGES_FILE    고정한 커밋이 적힌 파일. 기본은 environments/local/images.yaml
#   CONNECT_IMAGE_DIR  Connect 이미지의 Dockerfile이 있는 폴더. 기본은 connectors/connect-image
#   PUSH_RETRY_DELAY   올리기가 실패한 뒤 다시 올리기까지 쉬는 시간(초). 기본 10
set -euo pipefail

# shellcheck source=scripts/cluster.sh
source "$(dirname "$0")/cluster.sh"

REGISTRY="localhost:8444"
REPOSITORY="tidelake/streaming"
CONNECT_REPOSITORY="tidelake/connect"
CONNECT_IMAGE_DIR="${CONNECT_IMAGE_DIR:-$REPO_ROOT/connectors/connect-image}"
STREAMING_DIR="${STREAMING_DIR:-$REPO_ROOT/../streaming}"
export CONTRACTS_DIR="${CONTRACTS_DIR:-$REPO_ROOT/../contracts}"
IMAGES_FILE="${IMAGES_FILE:-$REPO_ROOT/environments/local/images.yaml}"
# 노드가 바쁠 때 Harbor core가 잠깐 재시작하면 push가 502로 끊긴다(2026-12-27). 몇 번 다시 올린다.
PUSH_ATTEMPTS=3
PUSH_RETRY_DELAY="${PUSH_RETRY_DELAY:-10}"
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

# 올리는 계정으로 저장소($1)에 태그($2)가 있는지 묻는다. 있으면 200, 없으면 404다.
manifest_status() {
  local token repository="$1"
  # 계정 이름과 비밀값을 명령 인자가 아니라 설정 파일로 넘긴다.
  printf 'user = "%s:%s"\n' "$(cat "$WORK_DIR/username")" "$(cat "$WORK_DIR/secret")" >"$WORK_DIR/curl-auth"
  token="$(curl --fail --silent --show-error --cacert "$WORK_DIR/ca.crt" --config "$WORK_DIR/curl-auth" \
    "https://$REGISTRY/service/token?service=harbor-registry&scope=repository:$repository:pull" |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["token"])')"
  printf 'header = "Authorization: Bearer %s"\n' "$token" >"$WORK_DIR/curl-token"
  curl --silent --show-error --output /dev/null --write-out '%{http_code}' \
    --cacert "$WORK_DIR/ca.crt" --config "$WORK_DIR/curl-token" --header "Accept: $MANIFEST_TYPES" \
    "https://$REGISTRY/v2/$repository/manifests/$2"
}

# 이미지($1)를 올린다. 실패하면 PUSH_RETRY_DELAY초 쉬고 PUSH_ATTEMPTS번까지 다시 올린다.
push_image() {
  local image="$1" attempt
  for ((attempt = 1; attempt <= PUSH_ATTEMPTS; attempt++)); do
    docker push --quiet "$image" >/dev/null && return 0
    ((attempt < PUSH_ATTEMPTS)) || break
    log "올리기가 실패해 ${PUSH_RETRY_DELAY}초 뒤에 다시 올린다(${attempt}/${PUSH_ATTEMPTS}번째 실패, $image)"
    sleep "$PUSH_RETRY_DELAY"
  done
  return 1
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
  docker login "$REGISTRY" --username "$(cat "$WORK_DIR/username")" --password-stdin \
    <"$WORK_DIR/secret" >/dev/null || return 1
  log "jar를 빌드한다($commit)"
  (cd "$source" && ./gradlew --no-daemon --no-watch-fs --quiet shadowJar) || return 1
  log "이미지를 빌드하고 올린다($image)"
  docker build --quiet --tag "$image" "$source" >/dev/null || return 1
  push_image "$image" || return 1
}

commit="$(awk '$1 == "streaming:" {print $2}' "$IMAGES_FILE")"
[[ "$commit" =~ ^[0-9a-f]{40}$ ]] || fail "$IMAGES_FILE 의 streaming이 40자 커밋 해시가 아니다: '$commit'"
image="$REGISTRY/$REPOSITORY:$commit"

read_secret registry harbor-robot-push username >"$WORK_DIR/username"
read_secret registry harbor-robot-push secret >"$WORK_DIR/secret"
read_secret registry harbor-tls 'ca\.crt' >"$WORK_DIR/ca.crt"

# 이미지($2)가 저장소($1)에 태그($3)로 없으면 나머지 인자의 명령으로 만들어 올린다.
ensure_image() {
  local repository="$1" image="$2" tag="$3" status
  shift 3
  status="$(manifest_status "$repository" "$tag")" || fail "저장소에 묻지 못했다: $image"
  case "$status" in
    200)
      log "$image: 이미 있다"
      ;;
    404)
      # 어느 단계에서 실패하든 어느 이미지인지 알린다.
      "$@" || fail "이미지를 올리지 못했다: $image"
      log "$image: 올렸다"
      ;;
    *)
      fail "저장소가 $status 로 답했다. 이미지를 확인하지 못했다: $image"
      ;;
  esac
}

build_and_push_connect() {
  local image="$1"
  docker login "$REGISTRY" --username "$(cat "$WORK_DIR/username")" --password-stdin \
    <"$WORK_DIR/secret" >/dev/null || return 1
  log "Connect 이미지를 빌드하고 올린다($image)"
  docker build --quiet --tag "$image" "$CONNECT_IMAGE_DIR" >/dev/null || return 1
  push_image "$image" || return 1
}

ensure_image "$REPOSITORY" "$image" "$commit" build_and_push "$commit" "$image"

connect_tag="$(awk '$1 == "connect:" {print $2}' "$IMAGES_FILE")"
[[ "$connect_tag" =~ ^[0-9]+\.[0-9]+\.[0-9]+-[0-9]+$ ]] ||
  fail "$IMAGES_FILE 의 connect가 <버전>-<번호> 형식이 아니다: '$connect_tag'"
connect_image="$REGISTRY/$CONNECT_REPOSITORY:$connect_tag"
ensure_image "$CONNECT_REPOSITORY" "$connect_image" "$connect_tag" build_and_push_connect "$connect_image"
