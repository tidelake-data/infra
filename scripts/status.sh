#!/usr/bin/env bash
# 준비되지 않은 구성 요소를 찾을 수 있게 상태를 출력한다(INFRA-R2). 읽기만 한다.
set -uo pipefail

# shellcheck source=scripts/cluster.sh
source "$(dirname "$0")/cluster.sh"

echo "== Application (이름, 동기화, 상태)"
kubectl --namespace argocd get applications \
  --output custom-columns='NAME:.metadata.name,SYNC:.status.sync.status,HEALTH:.status.health.status,MESSAGE:.status.operationState.message' \
  2>&1
echo
echo "== 준비되지 않은 Pod"
kubectl get pods --all-namespaces --no-headers 2>&1 | awk '$4 != "Running" && $4 != "Completed"'
echo
echo "== Kafka 리소스"
kubectl --namespace kafka get kafka,kafkanodepool,kafkatopic,kafkauser 2>&1
echo
echo "== ClickHouse"
kubectl --namespace clickhouse get clickhouseinstallation 2>&1
echo
echo "== 인증서"
kubectl get certificates --all-namespaces 2>&1
echo
echo "== 최근 경고 이벤트"
kubectl get events --all-namespaces --field-selector type=Warning --sort-by=.lastTimestamp 2>&1 | tail -n 30
