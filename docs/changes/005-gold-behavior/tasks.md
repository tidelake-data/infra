---
spec: 005   # 메인 레포 docs/changes/005-gold-behavior/spec.md
repo: infra
---

# 005 작업 목록 (infra)

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T1 | INFRA-R8 | `tests/static/test_declarations.py::test_infra_r8_*`(상한 20GiB) | 완료 |
| T2 | INFRA-R19 | `tests/static/test_declarations.py::test_infra_r19_*`(버전 고정, 평문 포트 없음), `tests/cluster/test_clickhouse.py::test_infra_r19_*`(평문 접속과 비밀번호 없는 접속 거부), `tests/cluster/test_gitops.py::test_infra_r10_*` | 완료 |
| T3 | INFRA-R20 | `tests/static/test_declarations.py::test_infra_r20_*`, `tests/cluster/test_clickhouse.py::test_infra_r20_*`(`streaming`은 `gold`에 쓰기, `e2e`는 읽기만) | 완료 |
| T4 | INFRA-R16 | `tests/static/test_declarations.py::test_infra_r16_*`, `tests/cluster/test_streaming_job.py::test_infra_r16_*`(`gold-behavior`의 배포 선언, 카탈로그 계정의 `gold` 권한) | 완료(변경 007의 T4) |

T2를 시작할 때 메인 설계의 "구현 전에 실측으로 확인할 것" 가운데 Altinity 오퍼레이터의 평문 포트 닫기와 ClickHouse의 메모리 2Gi를 먼저 확인한다. 안 되면 멈추고 설계를 고친다.
T4는 003의 T5(브랜치 `feat/003-streaming-job`)가 머지되고 이미지 저장소가 준비된 뒤에 한다. T1~T3은 그와 무관하게 할 수 있다.

## 실측 결과(2026-12-21, kind)

| 항목 | 결과 |
| --- | --- |
| Altinity 오퍼레이터 0.28.0에서 평문 포트를 모두 닫을 수 있는지 | 닫을 수 있다. 오퍼레이터의 `secure: "yes"`, `insecure: "no"`는 Pod와 서비스의 포트, 생존·준비 검사만 HTTPS로 바꾼다. 서버가 듣는 평문 포트는 설정 파일(`tls-only.xml`)로 지웠다. 서버 안에서 8123과 9000에 연결되지 않고 8443만 열려 있다. 오퍼레이터는 HTTPS로 붙어 로컬 CA로 서버 인증서를 검증하고(`verify: Strict`) 설치를 `Completed`로 끝낸다 |
| ClickHouse가 메모리 2Gi에서 뜨는지 | 뜬다. 클러스터 테스트를 돌린 뒤 686MiB를 쓴다(상한 2Gi). e2e의 양을 받는지는 메인 레포 e2e에서 본다 |

계속 떠 있는 컨테이너의 메모리 상한 합은 11.06GiB다(스트리밍 잡의 배포 선언은 아직 없다).

## 마무리

- [ ] 이 레포의 작업이 모두 끝났다(`CLAUDE.md`의 메모리 상한과 구조 표 포함)
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더를 삭제했다(마지막 PR에 포함)
