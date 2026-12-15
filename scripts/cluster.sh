#!/usr/bin/env bash
# 다른 스크립트가 불러 쓰는 공통 설정. 직접 실행하지 않는다.
# 사용자의 ~/.kube/config를 건드리지 않도록 이 레포 전용 kubeconfig를 쓴다.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export REPO_ROOT
export CLUSTER_NAME="tidelake"
export LOCAL_DIR="$REPO_ROOT/.local"
export KUBECONFIG="$LOCAL_DIR/kubeconfig"
# 호스트의 테스트와 도구가 읽는 접속 정보. git에 올라가지 않는다.
export CONNECTION_FILE="$REPO_ROOT/.env.local"

log() {
  printf '[%s] %s\n' "$(basename "$0" .sh)" "$*" >&2
}
