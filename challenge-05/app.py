"""Advent of Workflow - Challenge 05: The District Relay.

Child workflows: the parent `plan-delivery` starts one `plan-district` child
workflow per district (all at once), waits for all of them, then builds the
station-wide plan from what the children returned.

Each child runs its own chain of three activities:
  load-roster -> allocate-capacity -> seal-manifest
"""

import json
import math
import time

import dapr.ext.workflow as wf
from pydantic import BaseModel

HOUSEHOLDS_PER_SLEIGH_LOAD = 50


# --- Models -----------------------------------------------------------------


class District(BaseModel):
    district: str
    households: int


class PlanRequest(BaseModel):
    planId: str
    districts: list[District]


class Roster(BaseModel):
    district: str
    households: int


class Capacity(BaseModel):
    district: str
    households: int
    sleighLoads: int


class DistrictPlan(BaseModel):
    district: str
    households: int
    sleighLoads: int
    manifestId: str


class StationPlan(BaseModel):
    planId: str
    districts: list[DistrictPlan]
    totalHouseholds: int
    totalSleighLoads: int


# --- Workflows -----------------------------------------------------------------

wfr = wf.WorkflowRuntime()


@wfr.workflow(name="plan-delivery")
def plan_delivery(ctx: wf.DaprWorkflowContext, request: PlanRequest):
    request = PlanRequest.model_validate(request)

    # Start one child workflow per district, all at once. The child instance
    # IDs are derived from the parent's ID, so they are deterministic on replay.
    children = [
        ctx.call_child_workflow(
            plan_district,
            input=d.model_dump(),
            instance_id=f"{ctx.instance_id}-{d.district}",
        )
        for d in request.districts
    ]
    results = yield wf.when_all(children)

    # when_all keeps input order, so the districts stay in input order.
    plans = [DistrictPlan.model_validate(r) for r in results]
    return StationPlan(
        planId=request.planId,
        districts=plans,
        totalHouseholds=sum(p.households for p in plans),
        totalSleighLoads=sum(p.sleighLoads for p in plans),
    ).model_dump()


@wfr.workflow(name="plan-district")
def plan_district(ctx: wf.DaprWorkflowContext, district: District):
    district = District.model_validate(district)

    roster = yield ctx.call_activity(load_roster_activity, input=district.model_dump())
    capacity = yield ctx.call_activity(allocate_capacity_activity, input=roster)
    plan = yield ctx.call_activity(seal_manifest_activity, input=capacity)
    return plan


# --- Activities ----------------------------------------------------------------


@wfr.activity(name="load-roster")
def load_roster_activity(ctx: wf.WorkflowActivityContext, district: District) -> Roster:
    district = District.model_validate(district)
    return Roster(district=district.district, households=district.households)


@wfr.activity(name="allocate-capacity")
def allocate_capacity_activity(ctx: wf.WorkflowActivityContext, roster: Roster) -> Capacity:
    roster = Roster.model_validate(roster)
    return Capacity(
        district=roster.district,
        households=roster.households,
        sleighLoads=math.ceil(roster.households / HOUSEHOLDS_PER_SLEIGH_LOAD),
    )


@wfr.activity(name="seal-manifest")
def seal_manifest_activity(ctx: wf.WorkflowActivityContext, capacity: Capacity) -> DistrictPlan:
    capacity = Capacity.model_validate(capacity)
    return DistrictPlan(
        district=capacity.district,
        households=capacity.households,
        sleighLoads=capacity.sleighLoads,
        manifestId=f"MAN-{capacity.district}",
    )


# --- Entry point -----------------------------------------------------------------


def main():
    wfr.start()
    time.sleep(2)  # let the runtime connect to the sidecar

    plan = PlanRequest(
        planId="PLAN-24",
        districts=[
            District(district="north-ridge", households=120),
            District(district="glacier-bay", households=75),
            District(district="aurora-flats", households=210),
        ],
    )

    client = wf.DaprWorkflowClient()
    instance_id = client.schedule_new_workflow(
        plan_delivery, input=plan, instance_id=f"district-relay-{int(time.time())}"
    )
    print(f"Started parent workflow instance: {instance_id}")

    state = client.wait_for_workflow_completion(instance_id, timeout_in_seconds=60)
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
