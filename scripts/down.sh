#!/usr/bin/env bash
# 로컬 클러스터와 데이터, 접속 정보를 모두 지운다(INFRA-R1).
set -euo pipefail

# shellcheck source=scripts/cluster.sh
source "$(dirname "$0")/cluster.sh"

if kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
  log "클러스터를 지운다"
  kind delete cluster --name "$CLUSTER_NAME"
else
  log "클러스터가 없다"
fi
forget_user_kubeconfig
rm -rf "$LOCAL_DIR"
rm -f "$CONNECTION_FILE"
log "정리 완료"
