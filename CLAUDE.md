# infra

클러스터에 무엇이 어떤 버전으로 떠 있는지의 유일한 기준이다. 지금은 로컬(kind) 환경만 있다.
요구사항과 추적 색인은 메인 레포(`../../docs/capabilities/INFRA.md`, `../../docs/trace/INFRA.md`)에 있다.

## 구조

| 경로 | 내용 |
| --- | --- |
| `kind/cluster.yaml` | 로컬 클러스터의 노드와 호스트 포트(9094 Kafka, 8081 스키마 레지스트리, 8333 S3, 8181 카탈로그, 8443 ClickHouse, 8444 이미지 저장소, 8445 Argo CD, 8446 Grafana, 5433 원천 DB) |
| `argocd/root/` | 루트 Application 하나. 기본으로 `main`을 따라가고, `up.sh`에 `REVISION`을 주면 그 커밋이나 브랜치에 고정한다 |
| `argocd/local/` | 구성 요소별 Application과 반영 순서(sync wave) |
| `platform/<구성 요소>/` | 기성 시스템의 선언(Kafka, 토픽, 사용자, 인증서, ClickHouse와 그 계정 등) |
| `charts/schema-registry/` | 직접 만든 스키마 레지스트리 차트 |
| `charts/catalog-setup/`, `charts/registry-setup/` | 카탈로그와 이미지 저장소의 초기 설정 Job(계정, 권한). 다시 실행해도 결과가 같다 |
| `environments/local/` | 구성 요소별 values(자원 상한, 포트, 버전). `images.yaml`은 잡 이미지의 커밋, `streaming-job.values.yaml`은 잡 셋의 공통 값 |
| `charts/streaming-job/` | streaming의 Flink 잡 하나를 FlinkDeployment로 띄우는 차트. 잡 셋이 같이 쓴다 |
| `platform/commerce/`, `platform/cdc/` | 원천 DB(PostgreSQL, 테이블과 계정 포함)와 변경 수집(Kafka Connect, Debezium 커넥터, 지표 규칙). 메인 레포의 `CDC`, `CDCOPS`. `platform/cdc/`는 커넥터 상태(`connectorState`)를 값으로 받는 작은 차트다 |
| `connectors/connect-image/` | Kafka Connect 이미지(Debezium 플러그인과 Avro 컨버터). 태그는 `images.yaml`의 `connect`이고, 파일을 바꾸면 번호를 올린다 |
| `scripts/` | `up.sh`(띄우기), `down.sh`(지우기), `secrets.sh`(로컬 Secret), `images.sh`(잡 이미지를 저장소에 채우기), `status.sh`(상태 출력) |
| `contracts.lock` | 맞추는 `contracts`의 버전과 커밋 |
| `tests/static/` | 선언만으로 판정하는 검사(매 PR) |
| `tests/cluster/` | 실제 클러스터에 접속하는 검사(야간, 수동) |

## 명령

```bash
./scripts/up.sh                    # 클러스터와 모든 구성 요소를 띄운다. 띄운 뒤에는 main을 따라간다
REVISION=<브랜치나 커밋> ./scripts/up.sh   # push한 브랜치나 커밋(40자)의 선언으로 띄운다
STREAMING_JOBS=false ./scripts/up.sh   # 스트리밍 잡 셋을 빼고 띄운다(야간 워크플로가 이렇게 띄운다)
CDC_CONNECTOR_STATE=stopped ./scripts/up.sh   # 변경 수집 커넥터를 선언으로 멈춘다. 되돌릴 때는 값 없이 다시 실행한다
./scripts/down.sh                  # 클러스터와 데이터를 모두 지운다
./scripts/status.sh                # Application과 Pod 상태를 출력한다
uv run pytest                      # 정적 테스트(차트를 내려받는다)
uv run pytest -m restart           # 떠 있는 클러스터의 노드를 재시작해 회복을 본다(손으로만, 약 20분)
uv run pytest -m disrupt           # 잡과 수집기의 Pod를 지워 경보와 지표 보존을 본다(손으로만, 약 10분)
uv run pytest -m outage            # 커넥터를 멈춰 변경 보존과 WAL 경보를 본다(손으로만, 약 20분)
uv run pytest -m cluster           # 클러스터 테스트(up.sh로 띄우고 접속 정보를 환경변수로 올린 뒤)
uv run mypy && ruff check . && ruff format --check . && shellcheck scripts/*.sh
python3 .claude/harness/check.py   # 하네스 배포 파일이 고쳐지지 않았는지
```

작업을 끝내기 전에 정적 테스트와 lint를 돌리고 결과를 그대로 보고한다. 선언을 바꿨으면 클러스터 테스트도 돌린다.
야간 워크플로의 GitHub 러너(4 vCPU, 16GB)에는 잡 셋이 들어가지 않아 `jobs` 표식의 테스트(INFRA-R16, R23)를 뺀다. 잡이나 이미지 채우기를 바꿨으면 이 Mac에서 `uv run pytest -m lifecycle`과 `-m cluster`를 돌린다.

## 이 레포의 규칙

공통 작업 규칙은 메인 레포 `CLAUDE.md`에, 구조와 적용 방식은 `.claude/rules/infra.md`에 있다. 여기에는 자주 틀리는 것만 적는다.

- **클러스터에 직접 적용하지 않는다.** 구성 요소는 Argo CD가 반영한다. `kubectl apply`, `helm upgrade`를 손으로 실행하지 않고, 스크립트에도 Argo CD 설치·루트 Application·로컬 Secret 외에는 넣지 않는다(정적 테스트가 본다).
- **떠 있는 클러스터는 `main`을 따라간다.** `main`에 머지한 선언은 30초 안에 반영되기 시작한다. 끝에서 끝 검증을 돌리는 동안에는 머지하지 않는다.
- **브랜치의 선언을 확인하려면 push한 뒤 `REVISION=<브랜치> ./scripts/up.sh`로 띄운다.** Argo CD는 GitHub에 push된 것만 읽는다. 확인이 끝나면 `./scripts/up.sh`로 `main`에 되돌린다. `up.sh`는 이미지 커밋과 계약 버전도 체크아웃이 아니라 따라가는 커밋에서 읽는다.
- **모든 접속점은 TLS와 인증을 건다.** 평문 포트를 열거나 인증을 끄는 설정을 두지 않는다. 연결이 안 될 때 인증을 끄고 확인하지 않는다.
- **비밀값을 파일에 적지 않는다.** 선언에는 Secret의 이름과 키만 참조한다. `.env.local`과 `.local/`은 `up.sh`가 만드는 로컬 접속 정보이고 읽지 않는다. 테스트는 환경변수로 받는다.
- **버전은 정확히 고정한다.** 차트, 이미지, Kafka 버전에 범위나 `latest`를 쓰지 않는다. 올릴 때는 릴리스 노트를 확인하고 클러스터 테스트를 돌린다.
- **모든 컨테이너에 자원 요청과 상한을 준다.** 로컬의 메모리 상한 합은 22.5GiB를 넘지 않는다. 상한은 e2e 동안 잰 최대 사용량에 맞춘 값이다(표는 메인 레포 변경 007의 설계).
- **ClickHouse의 평문 포트는 서버 설정에서 지운다.** 오퍼레이터의 `secure`·`insecure` 값은 Pod와 서비스의 포트만 바꾼다. 서버가 듣는 포트는 `platform/clickhouse/installation.yaml`의 `tls-only.xml`이 정한다. 계정과 권한도 그 파일에 선언하고, 서버에는 비밀번호의 해시만 넘긴다.
- **이미지 저장소의 주소는 호스트와 노드에서 같다(`localhost:8444`).** Harbor가 토큰을 받을 주소로 자기 외부 주소를 알려 주기 때문이다. 노드의 8444는 `platform/registry/node.yaml`이 Harbor로 넘기고, 노드의 신뢰 설정도 그 DaemonSet이 쓴다. Harbor 차트에 박힌 기본 비밀값은 쓰지 않고 `harbor-secrets`에서 받는다.
- **잡 이미지는 `images.yaml`의 커밋으로 고정하고 클러스터의 저장소에서 받는다.** 새 클러스터에서는 `up.sh`가 `images.sh`로 옆 폴더의 `streaming`에서 그 커밋을 빌드해 올린다(JDK와 Docker가 필요하다). 잡 셋은 bronze, silver, cdc-tables, gold 순서로 뜬다. gold가 cdc-tables의 bronze 테이블을 읽기 때문이다(메인 레포 변경 014). 잡의 `FlinkDeployment`는 실행 중이어야 Healthy다.
- **S3 신원을 더하면 떠 있는 클러스터에는 들어가지 않는다.** `seaweedfs-s3-config`는 신원 전체를 한 문서로 담고 `secrets.sh`는 Secret을 새로 만들기만 한다. 키가 없는 신원은 `secrets.sh`가 경고하고, `down.sh` 뒤 `up.sh`로 다시 만들어야 들어간다. 카탈로그 계정(`polaris-principal-<이름>`)과 원천 DB 계정은 계정마다 판정해 떠 있는 클러스터에도 생긴다.
- **배치 잡의 계정 `batch`는 호스트의 Spark만 쓴다.** 카탈로그 역할 `batch_maintainer`는 테이블의 읽기·쓰기·속성 변경만 되고 만들거나 지우지 못한다. S3 신원은 `lakehouse`의 읽기·쓰기(삭제 포함)·목록만 된다. 클러스터에 컨테이너를 더하지 않는다(메인 레포 변경 016).
- **토픽과 사용자는 선언으로 관리한다.** 토픽 이름은 `contracts.lock`이 가리키는 커밋의 `topics.toml`과 같아야 한다. 토픽을 추가하면 그 토픽에 접근할 사용자의 권한도 같이 선언한다.
- 진행 중인 변경의 작업 목록은 `docs/changes/NNN-<slug>/tasks.md`에 둔다. spec과 설계는 메인 레포에 있다.
- `.harness.lock`에 적힌 파일(`.claude/`, `CONSTRAINTS.md`, `ruff.toml`, CI 워크플로, `lefthook.yml`)은 메인 레포에서 배포된 것이다. 여기서 고치지 않는다.
