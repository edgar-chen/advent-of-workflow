"""Advent of Workflow - Challenge 04: Reindeer Telemetry Array.

Monitor pattern with continue-as-new: each generation reads one cycle of
telemetry, records any threshold alerts, then either stops or waits on a
durable timer and continues as new with the next cycle and the alerts so far.
"""

import json
import time
from datetime import timedelta
from types import MappingProxyType

import dapr.ext.workflow as wf
from pydantic import BaseModel

INTERVAL = timedelta(seconds=3)
HEART_RATE_LIMIT = 85
HARNESS_TENSION_LIMIT = 400


# --- Models -----------------------------------------------------------------


class Alert(BaseModel):
    cycle: int
    metric: str
    value: int


class MonitorState(BaseModel):
    """Workflow input; carried into each new generation by continue-as-new."""

    reindeer: str
    cycle: int = 1
    cycleBudget: int
    alerts: list[Alert] = []


class TelemetryRequest(BaseModel):
    reindeer: str
    cycle: int


class Telemetry(BaseModel):
    reindeer: str
    cycle: int
    heartRate: int
    harnessTension: int
    flightReady: bool


class MonitorResult(BaseModel):
    reindeer: str
    status: str
    cyclesRun: int
    alertCount: int
    alerts: list[Alert]


# --- Telemetry table (read-only) -----------------------------------------------

# cycle: (heartRate, harnessTension, flightReady)
TELEMETRY = MappingProxyType(
    {
        "Comet": MappingProxyType(
            {
                1: (62, 310, False),
                2: (91, 320, False),
                3: (70, 455, False),
                4: (66, 300, True),
            }
        )
    }
)

# --- Workflow & activity -------------------------------------------------------

wfr = wf.WorkflowRuntime()


def check_thresholds(reading: Telemetry) -> list[Alert]:
    alerts = []
    if reading.heartRate > HEART_RATE_LIMIT:
        alerts.append(Alert(cycle=reading.cycle, metric="heartRate", value=reading.heartRate))
    if reading.harnessTension > HARNESS_TENSION_LIMIT:
        alerts.append(
            Alert(cycle=reading.cycle, metric="harnessTension", value=reading.harnessTension)
        )
    return alerts


@wfr.workflow(name="reindeer-monitor")
def reindeer_monitor(ctx: wf.DaprWorkflowContext, state: MonitorState):
    # After continue-as-new the input arrives as a plain dict: rebuild the model.
    state = MonitorState.model_validate(state)

    result = yield ctx.call_activity(
        read_telemetry_activity,
        input=TelemetryRequest(reindeer=state.reindeer, cycle=state.cycle),
    )
    reading = Telemetry.model_validate(result)
    alerts = state.alerts + check_thresholds(reading)

    if not ctx.is_replaying:
        print(
            f"[{ctx.instance_id}] cycle {reading.cycle}: heartRate={reading.heartRate} "
            f"harnessTension={reading.harnessTension} flightReady={reading.flightReady} "
            f"alerts so far={len(alerts)}",
            flush=True,
        )

    if reading.flightReady:
        status = "flight-ready"
    elif state.cycle == state.cycleBudget:
        status = "budget-exhausted"
    else:
        # Durable wait, then restart as a fresh generation carrying the state.
        yield ctx.create_timer(INTERVAL)
        next_state = MonitorState(
            reindeer=state.reindeer,
            cycle=state.cycle + 1,
            cycleBudget=state.cycleBudget,
            alerts=alerts,
        )
        ctx.continue_as_new(next_state.model_dump())
        return

    return MonitorResult(
        reindeer=state.reindeer,
        status=status,
        cyclesRun=state.cycle,
        alertCount=len(alerts),
        alerts=alerts,
    ).model_dump()


@wfr.activity(name="read-telemetry")
def read_telemetry_activity(ctx: wf.WorkflowActivityContext, request: TelemetryRequest) -> Telemetry:
    request = TelemetryRequest.model_validate(request)
    heart_rate, tension, flight_ready = TELEMETRY[request.reindeer][request.cycle]
    return Telemetry(
        reindeer=request.reindeer,
        cycle=request.cycle,
        heartRate=heart_rate,
        harnessTension=tension,
        flightReady=flight_ready,
    )


# --- Entry point -----------------------------------------------------------------


def main():
    wfr.start()
    time.sleep(2)  # let the runtime connect to the sidecar

    client = wf.DaprWorkflowClient()
    instance_id = client.schedule_new_workflow(
        reindeer_monitor,
        input=MonitorState(reindeer="Comet", cycle=1, cycleBudget=6, alerts=[]),
        instance_id=f"comet-monitor-{int(time.time())}",
    )
    print(f"Started workflow instance: {instance_id}")

    state = client.wait_for_workflow_completion(instance_id, timeout_in_seconds=120)
    print(f"Status: {state.runtime_status.name}")
    print("Output:")
    print(json.dumps(json.loads(state.serialized_output), indent=2))

    # Keep the app running so the Dapr Dev Dashboard can show the run.
    print("Open http://localhost:9090 to inspect the run. Press Ctrl+C to exit.")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        wfr.shutdown()


if __name__ == "__main__":
    main()
