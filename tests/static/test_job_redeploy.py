"""잡이 스스로 돌아오지 못할 때 지정한 체크포인트에서 다시 띄우는 값의 검증(INFRA-R28).

절차는 메인 레포의 docs/runbooks/streaming-job-not-running.md에 있다.
"""

from tests.static import manifests
from tests.static.manifests import ROOT

CHART = ROOT / "charts/streaming-job"
REQUIRED = (
    "images.streaming=0000000000000000000000000000000000000000",
    "image.repository=localhost:8444/tidelake/streaming",
    "imagePullSecret=registry-pull",
    "jar=/opt/flink/usrlib/bronze-behavior.jar",
    "s3.endpoint=https://seaweedfs-s3.storage.svc:8333",
    "s3.credentialsSecret=s3-credentials-streaming",
    "caSecret=streaming-local-ca",
)
CHECKPOINT = "s3://flink-state/bronze-behavior/checkpoints/job/chk-42"


def job_spec(*settings: str) -> manifests.Doc:
    docs = manifests.template(CHART, *REQUIRED, *settings, revision=None)
    found = [doc for doc in docs if doc.get("kind") == "FlinkDeployment"]
    assert len(found) == 1
    job: manifests.Doc = found[0]["spec"]["job"]
    return job


def test_infra_r28_job_is_not_redeployed_from_a_checkpoint_by_default() -> None:
    """[INFRA-R28] 값을 주지 않으면 잡은 오퍼레이터가 고른 마지막 상태에서 이어 간다."""
    job = job_spec()

    assert job["upgradeMode"] == "last-state"
    assert "initialSavepointPath" not in job
    assert "savepointRedeployNonce" not in job


def test_infra_r28_job_can_be_redeployed_from_a_named_checkpoint() -> None:
    """[INFRA-R28] 체크포인트 경로와 번호를 주면 잡을 그 체크포인트에서 다시 띄우는 선언이 된다."""
    job = job_spec(f"redeploy.from={CHECKPOINT}", "redeploy.nonce=1")

    assert job["initialSavepointPath"] == CHECKPOINT
    assert job["savepointRedeployNonce"] == 1


def test_infra_r28_job_runs_by_default() -> None:
    """[INFRA-R28] 값을 주지 않으면 잡은 실행 상태다."""
    assert job_spec()["state"] == "running"


def test_infra_r28_job_can_be_suspended_to_pin_its_last_checkpoint() -> None:
    """[INFRA-R28] 멈추는 값을 주면 잡이 멈춰 마지막 체크포인트가 남는다."""
    assert job_spec("suspended=true")["state"] == "suspended"
