"""Advent of Workflow - Challenge 06: Vacuum Tube Failure.

Activity retry policies + fan-out/fan-in + Dapr state store.

- `test-tube` is fanned out once per tube and scheduled with a RetryPolicy.
  It fails its first `failFirst` attempts on purpose; the runtime retries it.
  The attempt count lives in the Dapr state store, keyed by instance + tube.
- `order-replacement` is called with NO retry policy. It raises a
  NonRetryableError ("supplier closed"); the workflow catches the failure and
  records it in the report instead of failing.
"""

import json
import time
from datetime import timedelta

import dapr.ext.workflow as wf
from dapr.clients import DaprClient

# The SDK's built-in non-retryable error: the runtime never retries it,
# whatever retry policy the call has. Not re-exported from dapr.ext.workflow.
from dapr.ext.workflow._durabletask.task import NonRetryableError
from pydantic import BaseModel

STATE_STORE = "statestore"

TEST_TUBE_RETRY = wf.RetryPolicy(
    max_number_of_attempts=5,
    first_retry_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    max_retry_interval=timedelta(seconds=10),
)


# --- Models -----------------------------------------------------------------


class Tube(BaseModel):
    tubeId: str
    failFirst: int


class BankRequest(BaseModel):
    bankId: str
    tubes: list[Tube]
    supplier: str


class TubeResult(BaseModel):
    tubeId: str
    attempts: int


class ReplacementOrder(BaseModel):
    wornTubes: list[str]
    supplier: str


class ReplacementResult(BaseModel):
    status: str  # "ordered" | "failed"
    reason: str | None = None


class BankReport(BaseModel):
    bankId: str
    tubes: list[TubeResult]
    totalAttempts: int
    wornTubes: list[str]
    wornCount: int
    replacement: ReplacementResult


# --- Workflow -----------------------------------------------------------------

wfr = wf.WorkflowRuntime()


@wfr.workflow(name="test-tube-bank")
def test_tube_bank(ctx: wf.DaprWorkflowContext, request: BankRequest):
    request = BankRequest.model_validate(request)

    # Fan out: schedule every tube test first, each with the retry policy.
    tasks = [
        ctx.call_activity(test_tube_activity, input=t.model_dump(), retry_policy=TEST_TUBE_RETRY)
        for t in request.tubes
    ]
    # Fan in: wait for all of them together (results keep input order).
    results = [TubeResult.model_validate(r) for r in (yield wf.when_all(tasks))]

    worn = [r.tubeId for r in results if r.attempts > 1]

    # No retry policy: this failure is not worth retrying. Catch and record it.
    try:
        outcome = yield ctx.call_activity(
            order_replacement_activity,
            input=ReplacementOrder(wornTubes=worn, supplier=request.supplier).model_dump(),
        )
        replacement = ReplacementResult.model_validate(outcome)
    except wf.TaskFailedError as err:
        replacement = ReplacementResult(status="failed", reason=err.details.message)

    return BankReport(
        bankId=request.bankId,
        tubes=results,
        totalAttempts=sum(r.attempts for r in results),
        wornTubes=worn,
        wornCount=len(worn),
        replacement=replacement,
    ).model_dump()


# --- Activities ----------------------------------------------------------------


@wfr.activity(name="test-tube")
def test_tube_activity(ctx: wf.WorkflowActivityContext, tube: Tube) -> TubeResult:
    tube = Tube.model_validate(tube)
    key = f"{ctx.workflow_id}:{tube.tubeId}"  # "||" is reserved by Dapr

    # Read the attempt count, add one and save it, through the Dapr state API.
    with DaprClient() as dapr:
        stored = dapr.get_state(STATE_STORE, key).data
        attempts = (int(stored) if stored else 0) + 1
        dapr.save_state(STATE_STORE, key, str(attempts))

    if attempts <= tube.failFirst:
        raise RuntimeError(f"tube {tube.tubeId} flickered on attempt {attempts}")
    return TubeResult(tubeId=tube.tubeId, attempts=attempts)


@wfr.activity(name="order-replacement")
def order_replacement_activity(ctx: wf.WorkflowActivityContext, order: ReplacementOrder) -> ReplacementResult:
    order = ReplacementOrder.model_validate(order)
    if order.supplier == "closed":
        raise NonRetryableError("supplier closed")
    return ReplacementResult(status="ordered")


# --- Entry point -----------------------------------------------------------------


def main():
    wfr.start()
    time.sleep(2)  # let the runtime connect to the sidecar

    bank = BankRequest(
        bankId="B-3",
        tubes=[
            Tube(tubeId="T1", failFirst=2),
            Tube(tubeId="T2", failFirst=0),
            Tube(tubeId="T3", failFirst=1),
            Tube(tubeId="T4", failFirst=0),
            Tube(tubeId="T5", failFirst=2),
            Tube(tubeId="T6", failFirst=0),
        ],
        supplier="closed",
    )

    client = wf.DaprWorkflowClient()
    # A fresh instance ID every run, so the attempt counts start from zero.
    instance_id = client.schedule_new_workflow(
        test_tube_bank, input=bank, instance_id=f"tube-bank-{int(time.time())}"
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
