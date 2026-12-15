---
paths:
  - "charts/**"
  - "platform/**"
  - "environments/**"
  - "terraform/**"
  - "argocd/**"
  - "connectors/**"
  - "scripts/**"
  - "kind/**"
  - "tests/**"
---

# infra 규칙 (Helm, Terraform, Argo CD, Debezium)

운영에 떠 있는 버전 조합의 유일한 기준이 이 레포다. 구조 원칙은 `code-structure.md`를 따른다.

## 디렉터리 구조

```
infra/
├── kind/cluster.yaml           # 로컬 클러스터의 노드와 포트 매핑
├── contracts.lock              # 고정한 contracts 버전과 커밋
├── charts/
│   └── <component>/            # 직접 만든 서비스의 Helm 차트(streaming 잡, backend 등)
├── platform/
│   └── <component>/            # 기성 시스템(Kafka, SeaweedFS, ClickHouse 등): 공식 차트 버전과 기본 values
├── environments/
│   ├── local/                  # kind. 환경마다 같은 파일 구성
│   │   ├── <component>.values.yaml
│   │   └── images.yaml         # 서비스별 이미지 태그(커밋 SHA)
│   ├── staging/
│   └── prod/
├── argocd/
│   └── <environment>/          # 환경별 Application 정의
├── connectors/
│   └── <connector-name>.json   # Debezium 커넥터 설정
├── terraform/
│   ├── modules/<module>/       # 재사용 단위(네트워크, 클러스터, 스토리지)
│   └── envs/<environment>/     # 환경별 조립. 상태 저장소가 환경마다 다르다
├── scripts/                    # 로컬 클러스터 기동·정리
└── tests/
    ├── static/                 # 렌더링한 매니페스트 검사(매 PR)
    └── cluster/                # 실제 클러스터를 띄우는 검사(야간, 수동)
```

## 환경

- 환경 차이는 `environments/<환경>/`의 값 파일에만 둔다. 차트와 모듈에 환경 이름으로 분기하는 코드를 넣지 않는다.
- 모든 환경은 같은 차트와 같은 파일 구성을 쓴다. 로컬에만 있는 구성은 만들지 않는다.
- 이미지 태그는 `images.yaml`에 커밋 SHA로 적는다. `latest`나 브랜치 이름을 쓰지 않는다.
- 배포는 이 파일을 바꾸는 PR이다. 스테이징은 자동 반영, 운영은 승인 후 반영, 롤백은 그 PR을 되돌린다.

## 적용 방식

- 클러스터와 클라우드에 직접 적용하는 명령(`kubectl apply`, `helm upgrade`, `terraform apply`)은 사람도 에이전트도 손으로 실행하지 않는다. 클러스터는 Argo CD가, 클라우드 리소스는 CI가 반영한다.
- 로컬 kind도 Argo CD가 반영한다. 스크립트가 직접 하는 일은 클러스터 생성, Argo CD 설치, 루트 Application 적용, 로컬 Secret 생성뿐이다(ADR-0007).
- 로컬에서 선언을 바꿔 보려면 브랜치에 커밋하고 push한다. Argo CD는 push된 커밋만 읽는다.
- 변경 전에 무엇이 바뀌는지 확인한다(`helm template`과 diff, `terraform plan`). 결과를 PR에 붙인다.

## Helm

- 기성 시스템은 공식 차트를 버전 고정해서 쓴다. 차트를 복사해 고치지 않는다.
- 모든 컨테이너에 자원 요청·상한, 준비·생존 검사를 둔다.
- 외부 노출(Ingress)은 `api-gateway`에만 둔다. 다른 서비스는 클러스터 안에서만 닿게 한다.
- values에는 기본값과 다른 값만 적고, 그렇게 정한 이유를 주석으로 단다.
- 차트 이름과 릴리스 이름은 구성 요소 이름과 같게 한다.

## 비밀값

- 비밀값을 이 레포에 커밋하지 않는다. 값 파일에는 Secret의 이름과 키만 참조한다.
- 모든 접속점은 TLS와 인증을 건다. 평문이나 인증 없는 접속을 여는 설정은 로컬에도 두지 않는다(ADR-0007).
- 서비스마다 계정을 따로 두고 필요한 권한만 준다. 계정과 권한은 선언으로 관리한다.
- 필요한 Secret의 이름·키 목록은 구성 요소별 README에 적는다. 값은 적지 않는다.
- 상태 파일(`*.tfstate`)과 비밀 변수 파일(`*.secret.tfvars`)은 읽거나 커밋하지 않는다.

## Terraform

- 모듈은 `modules/`에, 환경별 조립은 `envs/`에 둔다. `envs/`에는 리소스를 직접 정의하지 않고 모듈 호출만 둔다.
- 공급자와 모듈 버전을 고정한다.
- 모든 `variable`과 `output`에 `description`을 단다. 리소스에는 프로젝트·환경 태그를 붙인다.
- 비용이 드는 리소스를 추가하거나 키우는 변경은 사용자 확인이 필요하다.

## Debezium 커넥터

- 커넥터 하나가 원천 DB 하나를 맡는다. 대상 테이블 목록을 명시하고 전체 스키마를 통째로 잡지 않는다.
- 토픽 이름과 메시지 형식은 `contracts`의 정의와 맞춘다.
- 복제 슬롯 이름, 스냅숏 방식, 하트비트 설정을 커넥터마다 명시한다. 커넥터가 멈추면 원천 DB의 WAL이 쌓이므로 관련 지표와 알림을 함께 둔다.

## 검사

| 대상 | 도구 |
| --- | --- |
| 매니페스트 | `helm lint`, `helm template` 결과에 kubeconform |
| Terraform | `terraform fmt -check`, `validate`, tflint |
| 워크플로 | actionlint |
| 커넥터 설정 | JSON 문법과 필수 키 검사 |
