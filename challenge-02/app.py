"""Advent of Workflow - Challenge 02: Assembly Bay Seven.

Fan-out / fan-in: schedule one `manufacture` activity per toy, wait for all of
them together, then build the crate manifest from their results.
"""

import json
import time

import dapr.ext.workflow as wf

# code: (weight in grams, defective)
TOY_CATALOGUE = {
    "TRAIN": (1200, False),
    "DOLL": (450, False),
    "KITE": (300, False),
    "ROBOT": (2100, False),
    "DRUM": (950, False),
    "BLOCKS": (600, False),
    "PUZZLE": (350, False),
    "YOYO": (80, True),
}

CRATE = {
    "crateId": "CR-7",
    "toys": ["TRAIN", "DOLL", "KITE", "ROBOT", "YOYO", "DRUM"],
}

wfr = wf.WorkflowRuntime()


@wfr.workflow(name="build-crate")
def build_crate(ctx: wf.DaprWorkflowContext, crate: dict):
    # Fan out: schedule every activity first, without waiting.
    tasks = [ctx.call_activity(manufacture, input=toy) for toy in crate["toys"]]

    # Fan in: wait for all of them together.
    results = yield wf.when_all(tasks)

    # Results come back in input order, so defective toys stay in input order.
    defective = [r["toy"] for r in results if r["defective"]]
    built = [r for r in results if not r["defective"]]

    return {
        "crateId": crate["crateId"],
        "toyCount": len(results),
        "builtCount": len(built),
        "defective": defective,
        "totalWeightGrams": sum(r["weightGrams"] for r in built),
    }


@wfr.activity(name="manufacture")
def manufacture(ctx: wf.WorkflowActivityContext, toy: str) -> dict:
    weight, defective = TOY_CATALOGUE[toy]
    return {"toy": toy, "weightGrams": weight, "defective": defective}


def main():
    wfr.start()
    time.sleep(2)  # let the runtime connect to the sidecar

    client = wf.DaprWorkflowClient()
    instance_id = client.schedule_new_workflow(build_crate, input=CRATE)
    print(f"Started workflow instance: {instance_id}")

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
