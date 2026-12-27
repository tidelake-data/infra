---
spec: 015   # 메인 레포 docs/changes/015-cdc-robustness/spec.md
repo: infra
---

# 015 작업 목록 (infra)

작업 하나는 요구사항 하나의 TDD 사이클(실패하는 테스트 → 구현 → 정리)이다.
결정과 이유는 design이나 ADR에, 벗어난 점과 발견한 문제는 PR 본문에, 후속 작업은 이슈나 메인 `docs/STATUS.md`에 쓴다.

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T1 | CDCOPS-R4 | `tests/static/test_cdc.py::test_cdcops_r4_*`, `test_cdc_r4_only_the_connector_and_the_fault_account_write_the_topic` | 완료 |
| T2 | CDCOPS-R6 | `tests/static/test_cdc.py::test_cdcops_r6_connector_sends_only_the_contract_columns` | 완료 |
| T3 | CDCOPS-R9 | `tests/static/test_cdc.py::test_cdcops_r9_slot_retains_at_most_1gb_of_wal` | 완료 |
| T4 | CDC-R2 | `tests/static/test_cdc.py::test_cdc_r2_*`, `test_cdc_r2_secrets_creates_a_missing_role_secret_on_a_running_cluster` | 완료 |
| T5 | OBS-R9 | `tests/static/test_monitoring.py::test_obs_r9_*` | 완료 |
| T6 | OBS-R10 | `tests/static/test_monitoring.py::test_obs_r10_*` | 완료 |
| T7 | OBS-R11 | `tests/static/test_monitoring.py::test_obs_r11_*` | 완료 |
| T8 | OBS-R6 | `tests/static/test_monitoring.py::test_obs_r6_pipeline_dashboard_shows_the_connector_and_the_slot` | 완료 |
| T9 | CDCOPS-R8 | `tests/static/test_connector_switch.py` | 완료 |
| T10 | CDCOPS-R1 | `tests/static/test_cdc.py::test_cdcops_r1_cdc_job_quarantines_to_the_cdc_topic` | 완료 |
| T11 | CDCOPS-R4, R6, R9, CDC-R2 | `tests/cluster/test_cdc.py`(`-m cluster`) | 코드 작성, 클러스터 미실행 |
| T12 | OBS-R9, R10 | `tests/cluster/test_monitoring.py`(`-m cluster`) | 코드 작성, 클러스터 미실행 |
| T13 | CDCOPS-R8, OBS-R11 | `tests/cluster/test_cdc_outage.py`(`-m outage`) | 코드 작성, 클러스터 미실행 |

## 마무리

- [ ] 이 레포의 작업이 모두 끝났다
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더를 삭제했다(마지막 PR에 포함)
