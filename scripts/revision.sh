#!/usr/bin/env bash
# up.sh가 불러 쓰는, Argo CD가 따라가는 대상을 구하는 함수. 직접 실행하지 않는다.
# REVISION(커밋 또는 브랜치)과 REPO_URL(Argo CD가 읽는 레포)이 있어야 한다.

# 40자 커밋 해시면 그 커밋에 고정하고, 아니면 브랜치를 따라간다(INFRA-R24).
pins_commit() {
  [[ "$REVISION" =~ ^[0-9a-f]{40}$ ]]
}

# 지금 반영되어야 하는 커밋. 브랜치는 원격의 최신 커밋이고, 원격에 없으면 빈 값이다.
# 로컬 체크아웃이 아니라 Argo CD가 읽는 원격을 본다(INFRA-R2).
target_commit() {
  if pins_commit; then
    echo "$REVISION"
  else
    git ls-remote "$REPO_URL" "refs/heads/$REVISION" | cut -f1
  fi
}

# 커밋($1)에 선언된 파일($2)의 내용. 체크아웃이 뒤처져 있어도 클러스터와 같은 선언을 읽는다.
declared_file() {
  if ! git cat-file -e "$1^{commit}" 2>/dev/null; then
    git fetch --quiet "$REPO_URL" "$1" || return 1
  fi
  git show "$1:$2"
}
