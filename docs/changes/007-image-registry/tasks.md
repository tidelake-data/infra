---
spec: 007   # 메인 레포 docs/changes/007-image-registry/spec.md
repo: infra
---

# 007 작업 목록 (infra)

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T1 | INFRA-R8 | `tests/static/test_declarations.py::test_infra_r8_*`(임시 한도 24GiB) | 완료 |
| T2 | INFRA-R21 | `tests/static/test_declarations.py::test_infra_r21_*`(버전 고정, 차트의 기본 비밀값 없음, TLS), `tests/cluster/test_registry.py::test_infra_r21_*`(익명·평문 거부), `tests/cluster/test_gitops.py::test_infra_r10_*` | 완료 |
| T3 | INFRA-R22 | `tests/static/test_registry_setup.py::test_infra_r22_*`(초기 설정이 만드는 프로젝트와 계정의 권한), `tests/cluster/test_registry.py::test_infra_r22_*`(올리는 계정은 올리기, 받는 계정은 받기만) | 완료 |
| T4 | INFRA-R16 | `tests/static/test_declarations.py::test_infra_r16_*`(태그 40자, 저장소 주소, 잡 셋), `tests/cluster/test_streaming_job.py::test_infra_r16_*`(잡 셋 실행 중, 카탈로그 계정의 `silver`·`gold` 권한) | 진행 중 |
| T5 | INFRA-R23 | `tests/static/test_images.py::test_infra_r23_*`(`images.sh`가 없는 태그만 빌드하고, 실패하면 이미지 이름을 출력한다), `tests/cluster/test_lifecycle.py::test_infra_r23_*`(새 클러스터에서 `up.sh` 하나로 잡 셋 실행 중) | 진행 중 |
| T6 | INFRA-R8 | `tests/static/test_declarations.py::test_infra_r8_*`(실측으로 낮춘 상한과 한도). 낮춘 뒤 `uv run pytest -m cluster`와 메인 `e2e/`가 통과한다 | 대기 |

T2를 시작할 때 메인 설계의 "구현 전에 실측으로 확인할 것" 가운데 노드의 저장소 설정(`certs.d`), 이 Mac의 Docker에서 올리기, 차트와 CloudNativePG의 TLS 접속을 먼저 확인한다. T3에서 로봇 계정의 비밀값 넣기를 확인한다. 안 되면 멈추고 설계를 고친다.
T4는 003의 T5와 005의 T4를 대신한다. 브랜치 `feat/003-streaming-job`의 차트와 bronze 선언을 가져오고, T4가 끝나면 그 두 변경 폴더의 남은 작업을 완료로 고친다.
T6은 메인 `e2e/`를 돌리는 동안 잰 컨테이너별 최대 사용량으로 한다. 결과 표는 메인 설계 문서에 적는다.

## 마무리

- [ ] 이 레포의 작업이 모두 끝났다(`CLAUDE.md`의 구조 표, 명령, 메모리 상한 포함)
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더와 003, 005의 변경 폴더를 삭제했다(마지막 PR에 포함)
