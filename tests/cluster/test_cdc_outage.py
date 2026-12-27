"""변경 수집 커넥터를 선언으로 멈춰 변경 보존과 경보를 검증한다(CDCOPS-R8, OBS-R11).

손으로만 돌린다.

    set -a; . ./.env.local; set +a
    uv run pytest -m outage    # 잡 셋까지 전부 준비된 클러스터에서 시작한다(약 20분)

`CDC_CONNECTOR_STATE=stopped ./scripts/up.sh`로 멈추고 `./scripts/up.sh`로 되돌린다. 브랜치로 띄운
클러스터라면 같은 `REVISION`을 환경변수로 주고 돌린다(up.sh가 그 값을 그대로 쓴다). 끝나면 커넥터는
실행 중이다.
"""

import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

import psycopg
import pytest

from tests.cluster.conftest import Connection, run
from tests.cluster.test_cdc import INSERTS, connect, connector_state, read_keys
from tests.cluster.test_monitoring import alert_states

pytestmark = [pytest.mark.outage, pytest.mark.jobs]

POLL_SECONDS = 5
STATE_WAIT_SECONDS = 5 * 60
ALERT_WAIT_SECONDS = 5 * 60
TOPIC_WAIT_SECONDS = 2 * 60
STOPPED_CHANGES = 50
# 경보 기준(64MiB)을 넘기려고 만드는 WAL.
# 1KiB 행은 TOAST 압축 대상(2KiB)보다 작아 그대로 WAL에 실린다.
WAL_FILL_ROWS = 80 * 1024
ALERTS = ("CdcConnectorNotRunning", "ReplicationSlotWalRetained")


def up(state: str) -> None:
    done = run("./scripts/up.sh", env={"CDC_CONNECTOR_STATE": state})
    assert done.returncode == 0, done.stderr[-4000:]


def wait_until(what: str, done: Callable[[], bool], seconds: float) -> None:
    deadline = time.monotonic() + seconds
    while not done():
        assert time.monotonic() < deadline, f"{seconds}초 안에 {what} 않았다"
        time.sleep(POLL_SECONDS)


def connector_is(state: str) -> bool:
    status = connector_state()
    return bool(status) and status["connector"]["state"] == state


@contextmanager
def connector_stopped() -> Iterator[None]:
    """커넥터를 선언으로 멈춘 동안을 연다. 실패해도 나갈 때 실행 상태로 되돌린다."""
    up("stopped")
    try:
        wait_until("커넥터가 멈추지", lambda: connector_is("STOPPED"), STATE_WAIT_SECONDS)
        yield
    finally:
        up("running")
        wait_until("커넥터가 다시 돌지", lambda: connector_is("RUNNING"), STATE_WAIT_SECONDS)


def firing(connection: Connection) -> dict[str, bool]:
    states = alert_states(connection)
    return {alert: "firing" in states.get(alert, set()) for alert in ALERTS}


def fill_wal(migrator: psycopg.Connection[Any]) -> None:
    """publication 밖의 테이블에 약 80MiB를 쓰고 지운다. 변경 레코드가 생기지 않는다."""
    migrator.execute("DROP TABLE IF EXISTS public.wal_fill")
    migrator.execute("CREATE TABLE public.wal_fill (payload text)")
    try:
        migrator.execute(
            "INSERT INTO public.wal_fill"
            " SELECT (SELECT string_agg(md5(random()::text || i || j), '')"
            "         FROM generate_series(1, 32) AS j)"
            " FROM generate_series(1, %s) AS i",
            (WAL_FILL_ROWS,),
        )
    finally:
        migrator.execute("DROP TABLE public.wal_fill")


def test_cdcops_r8_changes_made_while_stopped_arrive_once_after_restart(
    connection: Connection,
) -> None:
    """[CDCOPS-R8] 커넥터가 멈춘 동안 넣은 50건이 되돌린 뒤 토픽에 한 번씩 들어온다."""
    keys = [f"outage-{uuid.uuid4().hex[:12]}" for _ in range(STOPPED_CHANGES)]

    with connector_stopped(), connect(connection, "loadgen") as db:
        for key in keys:
            db.execute(INSERTS["products"], (key,))

    wanted = set(keys)
    found: list[str] = []
    deadline = time.monotonic() + TOPIC_WAIT_SECONDS
    while time.monotonic() < deadline:
        found = [key for key, _p, _o in read_keys(connection, "products") if key in wanted]
        if len(set(found)) == len(wanted):
            break
        time.sleep(POLL_SECONDS)

    assert set(found) == wanted
    assert len(found) == STOPPED_CHANGES


def test_obs_r11_alerts_fire_while_stopped_and_clear_after_restart(
    connection: Connection,
) -> None:
    """[OBS-R11] 멈춘 채 WAL 80MiB를 만들면 두 경보가 5분 안에 발화한다.

    되돌린 뒤 변경 한 건을 만들면 5분 안에 둘 다 꺼진다.
    """
    fired = dict.fromkeys(ALERTS, False)

    with connector_stopped():
        with connect(connection, "migrator") as migrator:
            fill_wal(migrator)
        deadline = time.monotonic() + ALERT_WAIT_SECONDS
        while time.monotonic() < deadline and not all(fired.values()):
            now = firing(connection)
            fired = {alert: fired[alert] or now[alert] for alert in ALERTS}
            time.sleep(POLL_SECONDS)

    # 커넥터는 읽는 테이블의 변경을 받아야 읽은 위치를 앞으로 보낸다.
    with connect(connection, "loadgen") as db:
        db.execute(INSERTS["products"], (f"outage-{uuid.uuid4().hex[:12]}",))
    wait_until(
        "두 경보가 꺼지지",
        lambda: not any(firing(connection).values()),
        ALERT_WAIT_SECONDS,
    )

    assert fired == dict.fromkeys(ALERTS, True)
