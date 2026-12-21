---
spec: 003   # 메인 레포 docs/changes/003-event-walking-skeleton/spec.md
repo: infra
---

# 003 작업 목록 (infra)

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T1 | INFRA-R17 | `tests/static/test_s3_identities.py::test_infra_r17_*`, `tests/cluster/test_object_storage.py::test_infra_r17_*` | 완료 |
| T2 | INGEST-R7 | `tests/cluster/test_schema_registry.py::test_ingest_r7_*` | 완료 |
| T3 | INFRA-R8 | `tests/static/test_declarations.py::test_infra_r8_*` (상한 13GiB) | 완료 |
| T4 | INFRA-R15 | `tests/cluster/test_catalog.py::test_infra_r15_*`, `tests/cluster/test_gitops.py::test_infra_r10_*` | 완료 |
| T5 | INFRA-R16 | `tests/static/test_declarations.py::test_infra_r16_*`, `tests/cluster/test_streaming_job.py::test_infra_r16_*` | 완료(변경 007의 T4) |

T4를 시작할 때 메인 설계의 "구현 전에 실측으로 확인할 것"을 먼저 확인한다.

## 마무리

- [ ] 이 레포의 작업이 모두 끝났다
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더를 삭제했다(마지막 PR에 포함)
