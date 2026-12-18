"""Challenge 08: Mission Control.

A launch sequence runs each stage as a child workflow, with a durable timer
between stages, then waits for a go-no-go external event before running the
ignite stage. A FastAPI app in front of it follows the async HTTP API pattern
for start and exposes the workflow management operations for one instance.
"""

import json
import time
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any, Literal

import dapr.ext.workflow as wf
import grpc
import uvicorn
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field

API_PORT = 8000
GO_NO_GO_EVENT = "go-no-go"

wfr = wf.WorkflowRuntime()


# --- models -----------------------------------------------------------------


class LaunchRequest(BaseModel):
    missionId: str = "XMAS-26"
    stages: list[str] = Field(default_factory=lambda: ["fuel", "align-gyros", "warm-engines"])
    holdSeconds: int = 30


class StageInput(BaseModel):
    missionId: str
    stage: str


class StageResult(BaseModel):
    stage: str
    status: Literal["complete"]


class GoNoGo(BaseModel):
    decision: Literal["go", "no-go"]


class LaunchResult(BaseModel):
    missionId: str
    status: Literal["launched", "scrubbed"]
    decision: Literal["go", "no-go"]
    stages: list[StageResult]
    stagesCompleted: int


class RerunRequest(BaseModel):
    eventId: int
    newInstanceId: str | None = None


# --- workflows --------------------------------------------------------------


@wfr.workflow(name="launch-stage")
def launch_stage_workflow(ctx: wf.DaprWorkflowContext, stage_input: dict):
    """One stage of the launch. Does no real work: reports the stage complete."""
    stage = StageInput.model_validate(stage_input)
    if not ctx.is_replaying:
        print(f"[{stage.missionId}] stage {stage.stage}: complete", flush=True)
    return StageResult(stage=stage.stage, status="complete").model_dump()


@wfr.workflow(name="launch-sequence")
def launch_sequence_workflow(ctx: wf.DaprWorkflowContext, launch_input: dict):
    launch = LaunchRequest.model_validate(launch_input)
    completed: list[StageResult] = []

    for index, stage in enumerate(launch.stages):
        if index > 0:
            ctx.set_custom_status(f"holding {launch.holdSeconds}s before {stage}")
            yield ctx.create_timer(timedelta(seconds=launch.holdSeconds))
        ctx.set_custom_status(f"running stage {stage}")
        result = yield ctx.call_child_workflow(
            launch_stage_workflow,
            input=StageInput(missionId=launch.missionId, stage=stage).model_dump(),
        )
        completed.append(StageResult.model_validate(result))

    ctx.set_custom_status("awaiting go-no-go")
    raw_decision = yield ctx.wait_for_external_event(GO_NO_GO_EVENT)
    decision = GoNoGo.model_validate(raw_decision).decision

    if decision == "go":
        ctx.set_custom_status("running stage ignite")
        result = yield ctx.call_child_workflow(
            launch_stage_workflow,
            input=StageInput(missionId=launch.missionId, stage="ignite").model_dump(),
        )
        completed.append(StageResult.model_validate(result))
        status = "launched"
    else:
        status = "scrubbed"

    ctx.set_custom_status(status)
    return LaunchResult(
        missionId=launch.missionId,
        status=status,
        decision=decision,
        stages=completed,
        stagesCompleted=sum(1 for s in completed if s.status == "complete"),
    ).model_dump()


# --- HTTP API ---------------------------------------------------------------


@asynccontextmanager
async def lifespan(app: FastAPI):
    wfr.start()
    time.sleep(2)
    app.state.client = wf.DaprWorkflowClient()
    try:
        yield
    finally:
        app.state.client.close()
        wfr.shutdown()


app = FastAPI(title="Mission Control", lifespan=lifespan)


def _client(request: Request) -> wf.DaprWorkflowClient:
    return request.app.state.client


def _json_or_none(raw: str | None) -> Any:
    """Decodes a stored payload; custom status is kept as a plain string."""
    if not raw:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw


def _rpc_error(err: grpc.RpcError) -> HTTPException:
    codes = {
        grpc.StatusCode.NOT_FOUND: 404,
        grpc.StatusCode.ALREADY_EXISTS: 409,
        grpc.StatusCode.INVALID_ARGUMENT: 400,
        grpc.StatusCode.FAILED_PRECONDITION: 409,
    }
    return HTTPException(status_code=codes.get(err.code(), 500), detail=err.details())


@app.post("/launches", status_code=202)
def start_launch(launch: LaunchRequest, request: Request):
    """Async HTTP API: schedule the workflow and return at once, without waiting."""
    instance_id = f"launch-{launch.missionId.lower()}-{int(time.time())}"
    _client(request).schedule_new_workflow(
        launch_sequence_workflow, input=launch.model_dump(), instance_id=instance_id
    )
    return {
        "instanceId": instance_id,
        "statusUrl": str(request.url_for("get_launch_status", instance_id=instance_id)),
    }


@app.get("/launches/{instance_id}")
def get_launch_status(instance_id: str, request: Request):
    state = _client(request).get_workflow_state(instance_id)
    if state is None:
        raise HTTPException(status_code=404, detail=f"no launch {instance_id}")
    return {
        "instanceId": state.instance_id,
        "workflow": state.name,
        "runtimeStatus": state.runtime_status.name,
        "customStatus": _json_or_none(state.serialized_custom_status),
        "createdAt": state.created_at,
        "lastUpdatedAt": state.last_updated_at,
        "output": _json_or_none(state.serialized_output),
    }


@app.post("/launches/{instance_id}/pause")
def pause_launch(instance_id: str, request: Request):
    try:
        _client(request).pause_workflow(instance_id)
    except grpc.RpcError as err:
        raise _rpc_error(err) from err
    return {"instanceId": instance_id, "action": "paused"}


@app.post("/launches/{instance_id}/resume")
def resume_launch(instance_id: str, request: Request):
    try:
        _client(request).resume_workflow(instance_id)
    except grpc.RpcError as err:
        raise _rpc_error(err) from err
    return {"instanceId": instance_id, "action": "resumed"}


@app.post("/launches/{instance_id}/terminate")
def terminate_launch(instance_id: str, request: Request):
    try:
        _client(request).terminate_workflow(instance_id, recursive=True)
    except grpc.RpcError as err:
        raise _rpc_error(err) from err
    return {"instanceId": instance_id, "action": "terminated"}


@app.post("/launches/{instance_id}/go-no-go")
def raise_go_no_go(instance_id: str, decision: GoNoGo, request: Request):
    try:
        _client(request).raise_workflow_event(
            instance_id, GO_NO_GO_EVENT, data=decision.model_dump()
        )
    except grpc.RpcError as err:
        raise _rpc_error(err) from err
    return {"instanceId": instance_id, "event": GO_NO_GO_EVENT, "data": decision.model_dump()}


@app.get("/launches/{instance_id}/history")
def get_launch_history(instance_id: str, request: Request):
    """Lists the history so the operator can pick an event ID to rerun from."""
    try:
        events = _client(request).get_workflow_history(instance_id)
    except grpc.RpcError as err:
        raise _rpc_error(err) from err
    return [
        {
            "eventId": e.event_id,
            "type": e.event_type.name,
            "name": e.name,
            "rerunnable": e.is_rerunnable,
        }
        for e in events
    ]


@app.post("/launches/{instance_id}/rerun", status_code=202)
def rerun_launch(instance_id: str, rerun: RerunRequest, request: Request):
    """Rerun a finished launch from a scheduled activity, created timer or created child workflow."""
    try:
        new_id = _client(request).rerun_workflow_from_event(
            instance_id, rerun.eventId, new_instance_id=rerun.newInstanceId
        )
    except grpc.RpcError as err:
        raise _rpc_error(err) from err
    return {
        "sourceInstanceId": instance_id,
        "eventId": rerun.eventId,
        "instanceId": new_id,
        "statusUrl": str(request.url_for("get_launch_status", instance_id=new_id)),
    }


@app.delete("/launches/{instance_id}")
def purge_launch(instance_id: str, request: Request):
    try:
        _client(request).purge_workflow(instance_id, recursive=True)
    except grpc.RpcError as err:
        raise _rpc_error(err) from err
    return {"instanceId": instance_id, "action": "purged"}


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=API_PORT, log_level="info")
