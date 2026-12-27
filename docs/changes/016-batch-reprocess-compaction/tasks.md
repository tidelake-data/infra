---
spec: 016   # 메인 레포 docs/changes/016-batch-reprocess-compaction/spec.md
repo: infra
---

# 016 작업 목록 (infra)

작업 하나는 요구사항 하나의 TDD 사이클(실패하는 테스트 → 구현 → 정리)이다.
결정과 이유는 design이나 ADR에, 벗어난 점과 발견한 문제는 PR 본문에, 후속 작업은 이슈나 메인 `docs/STATUS.md`에 쓴다.

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T1 | BATCH-R18 | `tests/static/test_batch_account.py::test_batch_r18_catalog_account_maintains_tables_but_cannot_create_or_drop`, `test_batch_r18_catalog_setup_mounts_the_batch_secret` | 완료 |
| T2 | BATCH-R18 | `tests/static/test_batch_account.py::test_batch_r18_s3_account_reaches_only_the_lakehouse_bucket` | 완료 |
| T3 | BATCH-R18 | `tests/static/test_batch_account.py::test_batch_r18_secrets_*` | 완료 |
| T4 | BATCH-R18 | `tests/static/test_batch_account.py::test_batch_r18_up_writes_the_batch_connection_entries`, `test_batch_r18_env_example_lists_the_batch_entries_without_values` | 완료 |
| T5 | BATCH-R18 | `tests/cluster/test_batch_account.py`(`-m cluster`) | 코드 작성, 클러스터 미실행 |

## 마무리

- [ ] 이 레포의 작업이 모두 끝났다
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더를 삭제했다(마지막 PR에 포함)
