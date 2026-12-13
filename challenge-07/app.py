"""Advent of Workflow - Challenge 07: Sleigh Bay Rollback.

Saga / compensation + task chaining + activity retry policies.

Four reservations run strictly in sequence, each with a retry policy:
  reserve-stock -> reserve-wrapping-line -> reserve-sleigh-bay -> assign-pilot

`assign-pilot` fails on every attempt when the pilot is unavailable. Once the
runtime has exhausted its retries, the workflow compensates: it runs the release
activity of every step that completed, in reverse order of completion, and then
finishes with an explicit "compensated" result instead of failing.
"""

import json
import time
from datetime import timedelta

import dapr.ext.workflow as wf
from pydantic import BaseModel

# Booking systems are flaky: transient failures are retried, not compensated.
RESERVATION_RETRY = wf.RetryPolicy(
    max_number_of_attempts=3,
    first_retry_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    max_retry_interval=timedelta(seconds=5),
)

# Releases must not be skipped because of a blip, so they get a retry policy too.
RELEASE_RETRY = wf.RetryPolicy(
    max_number_of_attempts=5,
    first_retry_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    max_retry_interval=timedelta(seconds=10),
)


# --- Models -----------------------------------------------------------------


class Booking(BaseModel):
    bookingId: str
    toy: str
    quantity: int
    wrappingLine: str
    sleighBay: str
    pilot: str
    pilotAvailable: bool


class StepResult(BaseModel):
    step: str
    detail: str


class BookingResult(BaseModel):
    bookingId: str
    status: str  # "booked" | "compensated"
    failedStep: str | None = None
    failureReason: str | None = None
    completedSteps: list[str]
    compensations: list[str]
    compensationsRun: int


# --- Workflow -----------------------------------------------------------------

wfr = wf.WorkflowRuntime()


@wfr.workflow(name="book-sleigh-run")
def book_sleigh_run(ctx: wf.DaprWorkflowContext, booking: Booking):
    booking = Booking.model_validate(booking)
    payload = booking.model_dump()

    # (step name, reserve activity, compensation name, compensation activity),
    # in booking order. The names match the activity registration names.
    steps = [
        ("reserve-stock", reserve_stock_activity, "release-stock", release_stock_activity),
        ("reserve-wrapping-line", reserve_wrapping_line_activity,
         "release-wrapping-line", release_wrapping_line_activity),
        ("reserve-sleigh-bay", reserve_sleigh_bay_activity,
         "release-sleigh-bay", release_sleigh_bay_activity),
        ("assign-pilot", assign_pilot_activity, None, None),  # last step: nothing to undo
    ]

    completed = []  # (step name, compensation name, compensation activity)
    failed_step = failure_reason = None

    for step, reserve, release_name, release in steps:
        try:
            # The retry policy lives on the call; the runtime does the retrying.
            yield ctx.call_activity(reserve, input=payload, retry_policy=RESERVATION_RETRY)
        except wf.TaskFailedError as err:
            # Reached only after the retry policy is exhausted.
            failed_step = step
            failure_reason = err.details.message
            break
        completed.append((step, release_name, release))

    if failed_step is None:
        return BookingResult(
            bookingId=booking.bookingId,
            status="booked",
            completedSteps=[step for step, _, _ in completed],
            compensations=[],
            compensationsRun=0,
        ).model_dump()

    # Compensate: release every completed step, last one first.
    compensations = []
    for _, release_name, release in reversed(completed):
        yield ctx.call_activity(release, input=payload, retry_policy=RELEASE_RETRY)
        compensations.append(release_name)

    return BookingResult(
        bookingId=booking.bookingId,
        status="compensated",
        failedStep=failed_step,
        failureReason=failure_reason,
        completedSteps=[step for step, _, _ in completed],
        compensations=compensations,
        compensationsRun=len(compensations),
    ).model_dump()


# --- Activities ----------------------------------------------------------------


@wfr.activity(name="reserve-stock")
def reserve_stock_activity(ctx: wf.WorkflowActivityContext, booking: Booking) -> StepResult:
    b = Booking.model_validate(booking)
    return StepResult(step="reserve-stock", detail=f"{b.quantity} x {b.toy}")


@wfr.activity(name="reserve-wrapping-line")
def reserve_wrapping_line_activity(ctx: wf.WorkflowActivityContext, booking: Booking) -> StepResult:
    b = Booking.model_validate(booking)
    return StepResult(step="reserve-wrapping-line", detail=b.wrappingLine)


@wfr.activity(name="reserve-sleigh-bay")
def reserve_sleigh_bay_activity(ctx: wf.WorkflowActivityContext, booking: Booking) -> StepResult:
    b = Booking.model_validate(booking)
    return StepResult(step="reserve-sleigh-bay", detail=b.sleighBay)


@wfr.activity(name="assign-pilot")
def assign_pilot_activity(ctx: wf.WorkflowActivityContext, booking: Booking) -> StepResult:
    b = Booking.model_validate(booking)
    if not b.pilotAvailable:
        raise RuntimeError(f"pilot {b.pilot} unavailable")
    return StepResult(step="assign-pilot", detail=b.pilot)


@wfr.activity(name="release-stock")
def release_stock_activity(ctx: wf.WorkflowActivityContext, booking: Booking) -> StepResult:
    b = Booking.model_validate(booking)
    return StepResult(step="release-stock", detail=f"{b.quantity} x {b.toy}")


@wfr.activity(name="release-wrapping-line")
def release_wrapping_line_activity(ctx: wf.WorkflowActivityContext, booking: Booking) -> StepResult:
    b = Booking.model_validate(booking)
    return StepResult(step="release-wrapping-line", detail=b.wrappingLine)


@wfr.activity(name="release-sleigh-bay")
def release_sleigh_bay_activity(ctx: wf.WorkflowActivityContext, booking: Booking) -> StepResult:
    b = Booking.model_validate(booking)
    return StepResult(step="release-sleigh-bay", detail=b.sleighBay)


# --- Entry point -----------------------------------------------------------------


def main():
    wfr.start()
    time.sleep(2)  # let the runtime connect to the sidecar

    booking = Booking(
        bookingId="BK-12",
        toy="TRAIN",
        quantity=40,
        wrappingLine="WL-2",
        sleighBay="BAY-4",
        pilot="Rudolph",
        pilotAvailable=False,
    )

    client = wf.DaprWorkflowClient()
    instance_id = client.schedule_new_workflow(
        book_sleigh_run, input=booking, instance_id=f"sleigh-run-{int(time.time())}"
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
