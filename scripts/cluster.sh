#!/usr/bin/env bash
# 다른 스크립트가 불러 쓰는 공통 설정. 직접 실행하지 않는다.
# 스크립트는 사용자의 현재 컨텍스트에 기대지 않도록 이 레포 전용 kubeconfig로 일한다.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export REPO_ROOT
export CLUSTER_NAME="tidelake"
export LOCAL_DIR="$REPO_ROOT/.local"
# 사용자가 평소 쓰는 kubeconfig. 아래에서 KUBECONFIG를 바꾸기 전의 값을 잡아 둔다.
# 스크립트가 다른 스크립트를 부를 때는 이미 잡아 둔 값을 그대로 쓴다.
export USER_KUBECONFIG="${USER_KUBECONFIG:-${KUBECONFIG:-$HOME/.kube/config}}"
export KUBECONFIG="$LOCAL_DIR/kubeconfig"
# 호스트의 테스트와 도구가 읽는 접속 정보. git에 올라가지 않는다.
export CONNECTION_FILE="$REPO_ROOT/.env.local"

log() {
  printf '[%s] %s\n' "$(basename "$0" .sh)" "$*" >&2
}

# 클러스터를 다시 만들면 인증서가 바뀐다. 사용자의 kubeconfig에도 새 접속 정보를 넣어
# 손으로 `kind export kubeconfig`를 하지 않아도 되게 한다(INFRA-R1).
sync_user_kubeconfig() {
  [[ "$USER_KUBECONFIG" == "$KUBECONFIG" ]] && return 0
  KUBECONFIG="$USER_KUBECONFIG" kind export kubeconfig --name "$CLUSTER_NAME" >/dev/null
}

# 지운 클러스터의 접속 정보가 사용자의 kubeconfig에 남지 않게 뺀다. 없어도 실패가 아니다.
forget_user_kubeconfig() {
  [[ "$USER_KUBECONFIG" == "$KUBECONFIG" ]] && return 0
  local entry
  for entry in context cluster user; do
    KUBECONFIG="$USER_KUBECONFIG" kubectl config "delete-$entry" "kind-$CLUSTER_NAME" >/dev/null 2>&1 || true
  done
}
