#!/usr/bin/env bash
# up.sh가 불러 쓰는, 조건이 참이 될 때까지 기다리는 함수. 직접 실행하지 않는다.
# DEADLINE(이 시각(초)이 지나면 포기), UP_TIMEOUT, UP_POLL_INTERVAL, UP_READY_STREAK, REPO_ROOT와
# log 함수가 있어야 한다.

# 기다리기를 포기하고 상태를 출력한 뒤 실패로 끝낸다.
give_up() {
  log "제한 시간(${UP_TIMEOUT}초) 안에 준비되지 않음: $1"
  "$REPO_ROOT/scripts/status.sh" || true
  exit 1
}

# 판정($2)이 참이 될 때까지 기다린다. 설명($1)은 시간을 넘겼을 때 출력한다.
wait_for() {
  local description="$1" check="$2"
  until "$check"; do
    if (($(date +%s) >= DEADLINE)); then
      give_up "$description"
    fi
    sleep "$UP_POLL_INTERVAL"
  done
}

# 판정($2)이 UP_READY_STREAK번 연속으로 참일 때까지 기다린다. 중간에 거짓이 되면 처음부터 센다.
# 한 순간 준비됐다가 Pod가 재시작하며 다시 흔들리는 상태를 준비 완료로 치지 않기 위해서다.
wait_steadily() {
  local description="$1" check="$2" streak=0
  while true; do
    if "$check"; then
      streak=$((streak + 1))
      ((streak >= UP_READY_STREAK)) && return 0
    else
      ((streak == 0)) || log "준비 상태가 ${streak}번 이어진 뒤 다시 흔들려 처음부터 센다: $description"
      streak=0
    fi
    if (($(date +%s) >= DEADLINE)); then
      give_up "$description"
    fi
    sleep "$UP_POLL_INTERVAL"
  done
}
