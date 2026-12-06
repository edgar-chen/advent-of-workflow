"""Advent of Workflow - Challenge 03: The Nice List Terminal.

External event raced against a durable timer: a borderline (grey) score waits
for an operator's `verdict` event, or falls back to the default after a timeout.

Starts two instances with the same input:
  run A - the app raises {"verdict": "naughty"} before the timer fires
  run B - nothing is raised, the timer fires and the default verdict applies
"""

import json
import time
from datetime import timedelta

import dapr.ext.workflow as wf

VERDICT_TIMEOUT = timedelta(seconds=30)
DEFAULT_VERDICT = "nice"
GIFT_BUDGET = {"nice": 100, "naughty": 0}

CHILD = {
    "childId": "C-104",
    "child": "Bo",
    "deeds": [
        {"deed": "shared sledge", "points": 20},
        {"deed": "fed reindeer", "points": 15},
        {"deed": "snowball at elf", "points": -10},
        {"deed": "tidied workshop", "points": 25},
    ],
}

wfr = wf.WorkflowRuntime()


def band_for(score: int) -> str:
    if score < 40:
        return "naughty"
    if score <= 60:
        return "grey"
    return "nice"


@wfr.workflow(name="judge-conduct")
def judge_conduct(ctx: wf.DaprWorkflowContext, child: dict):
    score = yield ctx.call_activity(score_conduct, input=child["deeds"])
    band = band_for(score)

    if band == "grey":
        # Race the operator's verdict event against a durable timer.
        verdict_event = ctx.wait_for_external_event("verdict")
        timeout = ctx.create_timer(VERDICT_TIMEOUT)
        winner = yield wf.when_any([verdict_event, timeout])

        if winner == verdict_event:
            verdict = verdict_event.get_result()["verdict"]
            decided_by = "operator"
        else:
            verdict = DEFAULT_VERDICT
            decided_by = "timeout"
    else:
        verdict = band
        decided_by = "score"

    return {
        "childId": child["childId"],
        "child": child["child"],
        "score": score,
        "band": band,
        "verdict": verdict,
        "decidedBy": decided_by,
        "giftBudget": GIFT_BUDGET[verdict],
    }


@wfr.activity(name="score-conduct")
def score_conduct(ctx: wf.WorkflowActivityContext, deeds: list[dict]) -> int:
    return sum(d["points"] for d in deeds)


def main():
    wfr.start()
    time.sleep(2)  # let the runtime connect to the sidecar

    client = wf.DaprWorkflowClient()
    run_a = client.schedule_new_workflow(judge_conduct, input=CHILD, instance_id=f"nice-list-A-{int(time.time())}")
    run_b = client.schedule_new_workflow(judge_conduct, input=CHILD, instance_id=f"nice-list-B-{int(time.time())}")
    print(f"Run A (operator verdict): {run_a}")
    print(f"Run B (timer fires):      {run_b}")

    # Run A: the operator answers before the timer fires.
    time.sleep(5)
    client.raise_workflow_event(run_a, "verdict", data={"verdict": "naughty"})
    print(f"Raised 'verdict' = naughty on {run_a}")

    # Run B: raise nothing; wait for the timer.
    for label, instance_id in (("A", run_a), ("B", run_b)):
        state = client.wait_for_workflow_completion(instance_id, timeout_in_seconds=120)
        print(f"\nRun {label} {instance_id}: {state.runtime_status.name}")
        print(json.dumps(json.loads(state.serialized_output), indent=2))

    # Keep the app running so the Dapr Dev Dashboard can show the runs.
    print("\nOpen http://localhost:9090 to inspect the runs. Press Ctrl+C to exit.")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        wfr.shutdown()


if __name__ == "__main__":
    main()
