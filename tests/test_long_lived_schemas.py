import json
import pytest
from quantnet_mq import Code, EventType
from quantnet_mq.schema.models import (
    Status,
    Schedule,
    LongLivedSchedule,
    agentExperiment,
    agentExperimentResponse,
    agentCalibration,
    experimentControl,
    experimentControlResponse,
    experiment,
    monitor,
    scheduler,
)


def test_codes_and_event_types():
    assert Code.PAUSED.value == 9
    assert Code.RESOURCE_BUSY.value == 10
    assert EventType.LINK_STATE_UPDATE.value == "linkStateUpdate"
    assert EventType.LINK_CALIBRATION_STATE.value == "linkCalibrationState"
    assert EventType.EXPERIMENT_TICK.value == "experimentTick"
    assert EventType.AGENT_EXPERIMENT_TICK.value == "agentExperimentTick"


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

    ag_evt = monitor.MonitorEvent(
        rid="LBNL-Q",
        ts=1700000000.0,
        eventType=EventType.AGENT_EXPERIMENT_TICK.value,
        value={"exp_id": "exp-123", "agent_id": "LBNL-Q", "seq": 0, "epoch": 1, "status": "OK"},
    )
    assert json.loads(ag_evt.serialize())["eventType"] == "agentExperimentTick"


def test_long_lived_schedule_and_agent_experiment():
    sched = LongLivedSchedule(
        duration_sec=86400,
        interval_sec=60,
        max_iterations=100,
        on_out_of_spec="pause",
        execution_mode="periodic_burst",
        pause_extends_duration=True,
        yield_nodes_on_pause=True,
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
    assert serialized["payload"]["parameters"]["schedule"]["pause_extends_duration"] is True
    assert serialized["payload"]["parameters"]["schedule"]["yield_nodes_on_pause"] is True

    sched_obj = Schedule(
        startTime=1700000000.0,
        endTime=1700000010.0,
        freeIntervals=[[1700000000.0, 1700000005.0], [1700000006.0, 1700000010.0]],
    )
    get_sched_resp = scheduler.getScheduleResponse(
        status=Status(code=Code.OK.value, value=Code.OK.name),
        payload=sched_obj,
    )
    ser_sched = json.loads(get_sched_resp.serialize())
    assert ser_sched["payload"]["freeIntervals"] == [[1700000000.0, 1700000005.0], [1700000006.0, 1700000010.0]]

    resp = agentExperimentResponse(
        status=Status(code=Code.OK.value, value=Code.OK.name),
        experiments=[{"phase": "running", "exp_id": "exp-1"}],
    )
    assert len(resp.experiments) == 1


def test_legacy_long_lived_rpc_schemas_removed():
    for suffix in ("Start", "Pause", "Resume", "Stop", "Status"):
        assert not hasattr(experiment, f"longLived{suffix}")
        assert not hasattr(experiment, f"longLived{suffix}Response")


def test_unified_experiment_submit_one_shot_and_long_lived_schemas():
    one_shot = experiment.submit(
        cmd="experiment.submit",
        agentId="controller",
        payload={
            "type": "one_shot",
            "exp_id": "exp-oneshot",
            "allocations": [
                {
                    "expName": "experiments/dds_output.py",
                    "parameters": [{"name": "rate", "value": 10}],
                    "startTime": 1700000000.0,
                    "durationSec": 0.002,
                }
            ],
        },
    )
    assert one_shot.payload.exp_id == "exp-oneshot"
    assert float(one_shot.payload.allocations[0].startTime) == 1700000000.0
    assert float(one_shot.payload.allocations[0].durationSec) == 0.002

    ll_req = experiment.submit(
        cmd="experiment.submit",
        agentId="controller",
        payload={
            "type": "long_lived",
            "exp_id": "exp-reattach",
            "allocations": [
                {
                    "expName": "experiments/dds_output.py",
                    "className": "DdsOutput",
                    "parameters": [{"name": "rate", "value": 10}],
                }
            ],
            "schedule": {
                "execution_mode": "periodic_burst",
                "t0_ts": 1700000010.0,
                "interval_sec": 2.0,
                "duration_sec": 30.0,
                "seq_dur_sec": 0.2,
                "max_iterations": 15,
                "epoch": 2,
                "start_k": 4,
                "completed_ticks": 3,
                "allow_interleaving": False,
                "on_out_of_spec": "pause",
            },
        },
    )
    data = json.loads(ll_req.serialize())
    assert data["payload"]["exp_id"] == "exp-reattach"
    assert data["payload"]["allocations"][0]["className"] == "DdsOutput"
    assert data["payload"]["schedule"]["start_k"] == 4
    assert data["payload"]["schedule"]["completed_ticks"] == 3

    with pytest.raises(Exception):
        experiment.submit(
            cmd="experiment.submit",
            agentId="controller",
            payload={
                "type": "long_lived",
                "exp_id": "exp-bad",
                "allocations": [{"expName": "experiments/dds_output.py", "parameters": []}],
                "schedule": {
                    "execution_mode": "periodic_burst",
                    "t0_ts": 1700000010.0,
                    "interval_sec": 2.0,
                    "duration_sec": 30.0,
                    "epoch": 2,
                    "start_k": "not-an-int",
                },
            },
        )

    resp_one_shot = experiment.submitResponse(
        status=Status(code=Code.OK.value, value=Code.OK.name),
        expid="exp-oneshot",
    )
    assert resp_one_shot.expid == "exp-oneshot"

    resp_ll = experiment.submitResponse(
        status=Status(code=Code.OK.value, value=Code.OK.name),
        expid="exp-reattach",
        t0_ts=1700000010.0,
    )
    assert float(resp_ll.t0_ts) == 1700000010.0


def test_unified_experiment_lifecycle_rpc_schemas_and_server_coexistence():
    pause_req = experiment.pause(
        cmd="experiment.pause",
        agentId="controller",
        payload={"exp_id": "exp-1", "epoch": 2, "release_slots": True},
    )
    assert int(pause_req.payload.epoch) == 2

    pause_resp = experiment.pauseResponse(
        status=Status(code=Code.OK.value, value=Code.OK.name),
        exp_id="exp-1",
        state={"paused": True},
    )
    assert bool(pause_resp.state.paused) is True

    resume_req = experiment.resume(
        cmd="experiment.resume",
        agentId="controller",
        payload={"exp_id": "exp-1", "epoch": 3, "resume_t0_ts": 1700000020.0, "expires_at_ts": 1700000050.0},
    )
    assert int(resume_req.payload.epoch) == 3

    resume_resp = experiment.resumeResponse(
        status=Status(code=Code.OK.value, value=Code.OK.name),
        exp_id="exp-1",
        state={"paused": False},
    )
    assert bool(resume_resp.state.paused) is False

    cancel_req = experiment.cancel(
        cmd="experiment.cancel",
        agentId="controller",
        payload={"exp_id": "exp-1"},
    )
    assert cancel_req.payload.exp_id == "exp-1"

    cancel_resp = experiment.cancelResponse(
        status=Status(code=Code.OK.value, value=Code.OK.name),
        exp_id="exp-1",
        result={"status": "stopped"},
    )
    assert cancel_resp.result.status == "stopped"

    state_req = experiment.getState(
        cmd="experiment.getState",
        agentId="controller",
        payload={"exp_id": "exp-1"},
    )
    assert state_req.payload.exp_id == "exp-1"

    state_summary_req = experiment.getState(
        cmd="experiment.getState",
        agentId="controller",
        payload={},
    )
    assert state_summary_req.cmd == "experiment.getState"

    state_no_payload_req = experiment.getState(
        cmd="experiment.getState",
        agentId="controller",
    )
    assert state_no_payload_req.agentId == "controller"

    state_resp = experiment.getStateResponse(
        status=Status(code=Code.OK.value, value=Code.OK.name),
        exp_id="exp-1",
        state={"epoch": 3, "completed_ticks": 4},
    )
    assert int(state_resp.state.epoch) == 3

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
        cmd="experiment.pause",
        agentId="api",
        payload={"exp_id": "exp-1", "yield_nodes": True},
    )
    assert bool(ctrl.payload.yield_nodes) is True

    ctrl_ticks = experimentControl(
        cmd="experiment.get_ticks",
        agentId="api",
        payload={"exp_id": "exp-1", "limit": 50, "offset": 0, "since_seq": 5},
    )
    assert ctrl_ticks.payload.since_seq == 5

    resp = experimentControlResponse(
        status=Status(code=Code.OK.value, value=Code.OK.name),
        exp_id="exp-1",
        ticks=[{"seq": 6}],
        total=1,
        summary={"last_seq": 6},
    )
    assert resp.exp_id == "exp-1"


def test_tier1_continuous_schedule_and_sub_100ms_schemas():
    fast_sched = LongLivedSchedule(duration_sec=0.05, interval_sec=0.01)
    assert float(fast_sched.interval_sec) == 0.01
    assert float(fast_sched.duration_sec) == 0.05

    with pytest.raises(Exception):
        LongLivedSchedule(duration_sec=0.05, interval_sec=0.001)

    req_interval = scheduler.getSchedule(
        cmd="scheduler.getSchedule",
        agentId="controller",
        payload={"startTime": 1700000000.0, "endTime": 1700000010.0},
    )
    assert float(req_interval.payload.startTime) == 1700000000.0
    assert float(req_interval.payload.endTime) == 1700000010.0

    sched_free = Schedule(
        startTime=1700000000.0,
        endTime=1700000005.0,
        freeIntervals=[[1700000000.0, 1700000002.5], [1700000003.0, 1700000005.0]],
    )
    resp_free = scheduler.getScheduleResponse(
        status=Status(code=Code.OK.value, value=Code.OK.name),
        payload=sched_free,
    )
    ser_free = json.loads(resp_free.serialize())
    assert ser_free["payload"]["freeIntervals"] == [[1700000000.0, 1700000002.5], [1700000003.0, 1700000005.0]]

    resp_empty = scheduler.getScheduleResponse(
        status=Status(code=Code.OK.value, value=Code.OK.name),
        payload=Schedule(startTime=1700000000.0, endTime=1700000005.0, freeIntervals=[]),
    )
    assert json.loads(resp_empty.serialize())["payload"]["freeIntervals"] == []

    cont_submit = experiment.submit(
        cmd="experiment.submit",
        agentId="controller",
        payload={
            "type": "submit",
            "exp_id": "exp-cont",
            "allocations": [
                {
                    "expName": "experiments/dds_output.py",
                    "parameters": [{"name": "rate", "value": 10}],
                    "startTime": 1700000000.015,
                    "durationSec": 0.002,
                }
            ],
        },
    )
    ser_cont = json.loads(cont_submit.serialize())
    assert ser_cont["payload"]["allocations"][0]["startTime"] == 1700000000.015
    assert ser_cont["payload"]["allocations"][0]["durationSec"] == 0.002


def test_hardware_window_offload_schemas():
    hw_sched = LongLivedSchedule(
        duration_sec=10.0,
        interval_sec=0.2,
        micro_interval_us=50.0,
        micro_pulses=200,
    )
    assert float(hw_sched.micro_interval_us) == 50.0
    assert int(hw_sched.micro_pulses) == 200

    with pytest.raises(Exception):
        LongLivedSchedule(duration_sec=10.0, interval_sec=0.2, micro_interval_us=0.0005)
    with pytest.raises(Exception):
        LongLivedSchedule(duration_sec=10.0, interval_sec=0.2, micro_pulses=0)

    hw_submit = experiment.submit(
        cmd="experiment.submit",
        agentId="controller",
        payload={
            "type": "long_lived",
            "exp_id": "exp-hw",
            "allocations": [{"expName": "experiments/dds_output.py", "parameters": []}],
            "schedule": {
                "execution_mode": "periodic_burst",
                "t0_ts": 1700000010.0,
                "interval_sec": 0.2,
                "duration_sec": 10.0,
                "seq_dur_sec": 0.01,
                "micro_interval_us": 50.0,
                "micro_pulses": 200,
                "epoch": 1,
            },
        },
    )
    ser_hw = json.loads(hw_submit.serialize())
    assert ser_hw["payload"]["schedule"]["micro_interval_us"] == 50.0
    assert ser_hw["payload"]["schedule"]["micro_pulses"] == 200


def test_periodic_link_calibration_and_oob_schemas():
    sched_default = LongLivedSchedule(duration_sec=10.0, interval_sec=1.0)
    assert str(sched_default.on_link_calibration) == "pause"

    sched_reject = LongLivedSchedule(duration_sec=10.0, interval_sec=1.0, on_link_calibration="reject")
    assert str(sched_reject.on_link_calibration) == "reject"

    with pytest.raises(Exception):
        LongLivedSchedule(duration_sec=10.0, interval_sec=1.0, on_link_calibration="invalid_mode")

    oob_sub = experiment.submit(
        cmd="experiment.submit",
        agentId="controller",
        payload={
            "type": "submit",
            "exp_id": "cal-oob-1",
            "out_of_band": True,
            "allocations": [
                {"expName": "calibration.calibration", "parameters": [], "startTime": 1700000010.0, "durationSec": 1.0}
            ],
        },
    )
    assert json.loads(oob_sub.serialize())["payload"]["out_of_band"] is True

    cal_req = agentCalibration(
        cmd="calibrate",
        agentId="api",
        payload={
            "type": "startPeriodic",
            "parameters": {
                "type": 1,
                "src": "LBNL-Q",
                "dst": "LBNL-BSM",
                "power": 0.1,
                "cal_light": "H",
                "periodicity_sec": 30.0,
                "early_shift_sec": 2.0,
                "max_delay_sec": 5.0,
                "duration_sec": 3.0,
                "in_band": False,
            },
        },
    )
    ser_cal = json.loads(cal_req.serialize())
    assert ser_cal["payload"]["parameters"]["periodicity_sec"] == 30.0
    assert ser_cal["payload"]["parameters"]["in_band"] is False

    evt = monitor.MonitorEvent(
        rid="LBNL-Q->LBNL-BSM",
        ts=1700000010.0,
        eventType=EventType.LINK_CALIBRATION_STATE.value,
        value={"src": "LBNL-Q", "dst": "LBNL-BSM", "state": "IN_SPEC"},
    )
    assert json.loads(evt.serialize())["eventType"] == "linkCalibrationState"
