---
spec: 002   # 메인 레포 docs/changes/002-local-platform/spec.md
repo: infra
---

# 002 작업 목록 (infra)

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T1 | INFRA-R8 | `tests/static/test_declarations.py::test_infra_r8_*` | 대기 |
| T2 | INFRA-R9 | `tests/static/test_declarations.py::test_infra_r9_*` | 대기 |
| T3 | INFRA-R4 | `tests/static/test_declarations.py::test_infra_r4_declared_topics_match_the_pinned_contract` | 대기 |
| T4 | INFRA-R10 | `tests/static/test_declarations.py::test_infra_r10_*` | 대기 |
| T5 | INFRA-R14 | `tests/static/test_declarations.py::test_infra_r14_*` | 대기 |
| T6 | INFRA-R1, R2, R3 | `tests/cluster/test_lifecycle.py::test_infra_r1_*`, `test_infra_r2_*`, `test_infra_r3_*` | 대기 |
| T7 | INFRA-R10 | `tests/cluster/test_gitops.py::test_infra_r10_*` | 대기 |
| T8 | INFRA-R5, R11, R12, R13 | `tests/cluster/test_kafka.py::test_infra_r*` | 대기 |
| T9 | INFRA-R6, R11, R12 | `tests/cluster/test_schema_registry.py::test_infra_r*` | 대기 |
| T10 | INFRA-R7, R11, R12 | `tests/cluster/test_object_storage.py::test_infra_r*` | 대기 |

## 마무리

- [ ] 이 레포의 작업이 모두 끝났다
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더를 삭제했다(마지막 PR에 포함)
