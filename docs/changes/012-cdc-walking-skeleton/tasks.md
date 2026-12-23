# 012 CDC 한 줄 관통: infra 작업

spec과 design은 메인 레포 `docs/changes/012-cdc-walking-skeleton/`에 있다.

| # | 작업 | 요구사항 | 통과할 테스트 | 상태 |
| --- | --- | --- | --- | --- |
| 1 | 원천 DB(인증서, 계정, 테이블, 초기 상품, 호스트 포트)와 계정의 Secret | CDC-R1, R2, R3, R5 | `tests/static/test_cdc.py`, `tests/cluster/test_cdc.py` | 선언 완료, 클러스터 검사 대기 |
| 2 | 변경 토픽, Kafka 사용자 `connect`, Connect 이미지와 `images.sh` | CDC-R4 | 같은 파일 | 선언 완료, 클러스터 검사 대기 |
| 3 | `KafkaConnect`와 커넥터 | CDC-R4, R5, R6 | 같은 파일 | 선언 완료, 클러스터 검사 대기 |
| 4 | 잡 `silver-products` 배포와 경보 규칙 | CDC-R8 | 같은 파일, `tests/static/test_monitoring.py` | 선언 완료, 클러스터 검사 대기 |
| 5 | 자원 조정과 메모리 한도 22GiB | INFRA-R8 | `tests/static/test_declarations.py` | 완료 |
