---
spec: 014   # 메인 레포 docs/changes/014-product-enrichment/spec.md
repo: infra
---

# 014 작업 목록 (infra)

작업 하나는 요구사항 하나의 TDD 사이클(실패하는 테스트 → 구현 → 정리)이다.
결정과 이유는 design이나 ADR에, 벗어난 점과 발견한 문제는 PR 본문에, 후속 작업은 이슈나 메인 `docs/STATUS.md`에 쓴다.

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T1 | ENRICH-R13 | `tests/static/test_enrich.py::test_enrich_r13_jobs_start_bronze_silver_cdc_tables_then_gold` | 완료 |
| T2 | ENRICH-R13 | `tests/static/test_enrich.py::test_enrich_r13_pinned_contract_defines_the_category_table` | 완료 |
| T3 | ENRICH-R13 | `tests/static/test_enrich.py::test_enrich_r13_streaming_jobs_stay_four_within_the_local_budget` | 완료 |
| T4 | ENRICH-R13 | `tests/static/test_enrich.py::test_enrich_r13_gold_waits_for_the_catalog_holding_bronze_tables`, `test_enrich_r13_gold_catalog_account_reads_bronze_tables`, `test_enrich_r13_clickhouse_account_of_gold_covers_every_gold_table` | 완료 |
| T5 | ENRICH-R13 | `environments/local/images.yaml`의 `streaming`을 streaming의 014 커밋으로 올린다(`tests/static/test_images.py`) | 대기(streaming PR 머지 뒤) |

## 마무리

- [ ] 이 레포의 작업이 모두 끝났다
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더를 삭제했다(마지막 PR에 포함)
