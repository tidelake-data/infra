# infra

[tidelake-data/platform](https://github.com/tidelake-data/platform)의 클러스터에 무엇을 어떤 버전으로 띄울지 적어 둔 선언이다. 지금은 로컬(kind) 환경만 있다. 명령 하나로 Kafka부터 Flink 잡까지 전부 띄우고, 명령 하나로 지운다.

## 띄우는 것

| 묶음 | 구성 요소 |
| --- | --- |
| 기반 | cert-manager, 로컬 CA와 인증서 |
| 메시지 | Kafka(Strimzi, KRaft), 스키마 레지스트리 |
| 저장 | SeaweedFS(S3 API), Iceberg REST 카탈로그(Polaris), PostgreSQL(CloudNativePG) |
| 처리 | Flink 오퍼레이터, 스트리밍 잡 bronze·silver·gold |
| 조회 | ClickHouse |
| 이미지 | Harbor(클러스터 안의 이미지 저장소) |
| 반영 | Argo CD |

모든 접속점은 TLS와 인증을 건다. 계정은 서비스마다 따로 두고 자기에게 허용된 것만 할 수 있다. 비밀값은 git에 없고 클러스터 안에서 만들어진다.

배치 잡([batch](https://github.com/tidelake-data/batch)의 재처리와 테이블 유지보수)은 클러스터가 아니라 호스트에서 돈다. 이 레포는 그 계정 `batch`만 선언한다. 카탈로그에서는 있는 테이블을 읽고 커밋할 수 있지만 만들거나 지우지 못하고, S3에서는 `lakehouse` 버킷만 읽고 쓰고 지울 수 있다. 접속 정보는 `.env.local`의 `CATALOG_BATCH_*`, `S3_BATCH_*`다.

## 띄우는 방식

```
up.sh ──→ kind 클러스터 ──→ Argo CD ──→ 루트 Application ──→ 구성 요소별 Application 19개
                                            (GitHub의 main을 30초마다 확인해 순서대로 반영)
```

스크립트가 직접 하는 일은 클러스터 생성, Argo CD 설치, 루트 Application 적용, 로컬 Secret 생성, 잡 이미지 채우기뿐이다. 나머지는 Argo CD가 이 레포의 `main`에서 읽어 반영한다. 띄운 뒤에는 `main`에 머지한 선언이 다시 실행하지 않아도 반영된다.

## 실행

kind, kubectl, helm, Docker, JDK 21, [uv](https://docs.astral.sh/uv/)가 필요하다. [contracts](https://github.com/tidelake-data/contracts)와 [streaming](https://github.com/tidelake-data/streaming) 레포가 옆 폴더에 있어야 한다. Docker에는 CPU 10개와 메모리 24GB를 준 상태에서 확인했다.

```bash
./scripts/up.sh                          # 전부 띄운다(약 20분). 띄운 뒤에는 main을 따라간다
REVISION=<브랜치나 커밋> ./scripts/up.sh   # push한 브랜치나 커밋의 선언으로 띄운다
STREAMING_JOBS=false ./scripts/up.sh     # 스트리밍 잡 셋을 빼고 띄운다
./scripts/status.sh                      # Application과 Pod 상태
./scripts/down.sh                        # 클러스터와 데이터를 모두 지운다
```

`up.sh`가 끝나면 접속 정보가 `.env.local`과 `.local/`에 생긴다(이름 목록은 `.env.example`).

| 접속점 | 주소 |
| --- | --- |
| Kafka | `localhost:9094` |
| 스키마 레지스트리 | `https://localhost:8081` |
| S3 API | `https://localhost:8333` |
| Iceberg 카탈로그 | `https://localhost:8181/api/catalog` |
| ClickHouse | `https://localhost:8443` |
| 이미지 저장소 | `https://localhost:8444` |
| Argo CD 화면 | `https://localhost:8445` |
| 지표 조회 화면(Grafana) | `https://localhost:8446` |
| 원천 DB(PostgreSQL, TLS) | `localhost:5433`(DB `commerce`) |

## 구조

구성 요소 하나의 선언은 세 곳에 나뉘어 있다. 환경이 늘면 `environments/` 아래에 폴더만 더하면 되게 하기 위해서다.

| 경로 | 내용 |
| --- | --- |
| `argocd/root/` | 루트 Application 하나 |
| `argocd/local/` | 구성 요소별 Application과 반영 순서 |
| `environments/local/` | 구성 요소별 값(자원 상한, 포트, 버전). `images.yaml`은 잡 이미지의 커밋 |
| `platform/<구성 요소>/` | 기성 시스템의 선언(Kafka와 토픽·사용자, 인증서, ClickHouse 등) |
| `charts/` | 직접 만든 차트(스키마 레지스트리, 스트리밍 잡, 초기 설정 Job) |
| `kind/cluster.yaml` | 로컬 클러스터의 노드와 호스트 포트 |
| `scripts/` | 띄우기, 지우기, 상태 출력과 보조 스크립트 |
| `tests/static/` | 선언만으로 판정하는 검사(매 PR) |
| `tests/cluster/` | 실제 클러스터에 접속하는 검사(야간, 수동) |

## 검사

```bash
uv run pytest                 # 정적 테스트: 자원 상한의 합, 버전 고정, TLS와 인증, 비밀값 유무 등
uv run pytest -m cluster      # 떠 있는 클러스터에 접속하는 테스트(접속 정보를 환경변수로 올린 뒤)
```

자원 상한은 예산으로 묶여 있다. 계속 떠 있는 컨테이너의 메모리 상한 합은 22.5GiB 이하, CPU 상한 합은 12코어 이하이고, 넘으면 정적 테스트가 실패한다.

요구사항과 현재 동작은 메인 레포의 [`docs/capabilities/INFRA.md`](https://github.com/tidelake-data/platform/blob/main/docs/capabilities/INFRA.md)에, 작업 규칙은 이 레포의 `CLAUDE.md`에 있다.
