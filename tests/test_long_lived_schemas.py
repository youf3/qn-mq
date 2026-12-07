import json
from quantnet_mq import Code, EventType
from quantnet_mq.schema.models import (
    Status,
    LongLivedSchedule,
    agentExperiment,
    agentExperimentResponse,
    experimentControl,
    experimentControlResponse,
    experiment,
    monitor,
)


def test_codes_and_event_types():
    assert Code.PAUSED.value == 9
    assert Code.RESOURCE_BUSY.value == 10
    assert EventType.LINK_STATE_UPDATE.value == "linkStateUpdate"
    assert EventType.EXPERIMENT_TICK.value == "experimentTick"


def test_status_supports_paused_and_resource_busy():
    paused = Status(code=Code.PAUSED.value, value=Code.PAUSED.name, reason="out of spec")
    busy = Status(code=Code.RESOURCE_BUSY.value, value=Code.RESOURCE_BUSY.name, message="node locked")
    assert json.loads(paused.serialize())["value"] == "PAUSED"
    assert json.loads(busy.serialize())["value"] == "RESOURCE_BUSY"


def test_monitor_event_accepts_experiment_tick():
    evt = monitor.MonitorEvent(
        rid="exp-123",
        ts=1700000000.0,
        eventType=EventType.EXPERIMENT_TICK.value,
        value={"exp_id": "exp-123", "seq": 0, "status": "OK"},
    )
    data = json.loads(evt.serialize())
    assert data["eventType"] == "experimentTick"
    assert data["value"]["seq"] == 0


def test_long_lived_schedule_and_agent_experiment():
    sched = LongLivedSchedule(
        duration_sec=86400,
        interval_sec=60,
        max_iterations=100,
        on_out_of_spec="pause",
        execution_mode="periodic_burst",
        tick_ttl_sec=3600,
    )
    req = agentExperiment(
        cmd="agentExperiment",
        agentId="client-1",
        payload={
            "type": "submit",
            "parameters": {
                "agentIds": ["LBNL-Q"],
                "expName": "Single Photon Generation",
                "expParameters": [],
                "schedule": json.loads(sched.serialize()),
            },
        },
    )
    serialized = json.loads(req.serialize())
    assert serialized["payload"]["parameters"]["schedule"]["tick_ttl_sec"] == 3600

    ctrl_only = agentExperiment(
        cmd="agentExperiment",
        agentId="client-1",
        payload={"type": "pause", "parameters": {"id": "exp-1"}},
    )
    assert ctrl_only.payload.type == "pause"

    resp = agentExperimentResponse(
        status=Status(code=Code.OK.value, value=Code.OK.name),
        ticks=[{"seq": 0}],
        total=1,
        summary={"ticks_completed": 1},
    )
    assert resp.total == 1


def test_resident_and_cleanup_schemas():
    start_req = experiment.startResident(
        cmd="experiment.startResident",
        agentId="controller",
        payload={
            "exp_id": "exp-1",
            "expName": "spg",
            "className": "SPG",
            "parameters": [{"name": "rate", "value": 10}],
        },
    )
    assert start_req.payload.exp_id == "exp-1"

    start_resp = experiment.startResidentResponse(
        status=Status(code=Code.OK.value, value=Code.OK.name),
        expid="exp-1",
    )
    assert start_resp.expid == "exp-1"

    check_req = experiment.checkResident(
        cmd="experiment.checkResident",
        agentId="controller",
        payload={"exp_id": "exp-1"},
    )
    assert check_req.payload.exp_id == "exp-1"

    check_resp = experiment.checkResidentResponse(
        status=Status(code=Code.OK.value, value=Code.OK.name),
        result={"photons_detected": 42},
    )
    assert check_resp.result.photons_detected == 42

    stop_req = experiment.stopResident(
        cmd="experiment.stopResident",
        agentId="controller",
        payload={"exp_id": "exp-1"},
    )
    assert stop_req.payload.exp_id == "exp-1"

    stop_resp = experiment.stopResidentResponse(
        status=Status(code=Code.OK.value, value=Code.OK.name),
        result={"status": "stopped"},
    )
    assert stop_resp.result.status == "stopped"

    cleanup_rpc = experiment.cleanUp(
        cmd="experiment.cleanUp",
        agentId="controller",
        payload={"expid": "exp-1:0"},
    )
    assert cleanup_rpc.payload.expid == "exp-1:0"

    cleanup_legacy = experiment.cleanUp(expid="exp-1:0", agentId="controller")
    assert cleanup_legacy.expid == "exp-1:0"


def test_experiment_control_schemas():
    ctrl = experimentControl(
        cmd="experiment.get_ticks",
        agentId="api",
        payload={"exp_id": "exp-1", "limit": 50, "offset": 0, "since_seq": 5},
    )
    assert ctrl.payload.since_seq == 5

    resp = experimentControlResponse(
        status=Status(code=Code.OK.value, value=Code.OK.name),
        exp_id="exp-1",
        ticks=[{"seq": 6}],
        total=1,
        summary={"last_seq": 6},
    )
    assert resp.exp_id == "exp-1"
