"""Advent of Workflow - Challenge 01: The Pneumatic Letter Tube.

Task chaining: one letter flows through three activities, strictly in sequence.
  extract-wishes -> check-nice-list -> assign-gift
"""

import json
import re
import time

import dapr.ext.workflow as wf

# Catalogue order matters: wishes are returned in this order, not letter order.
CATALOGUE = [
    ("bicycle", "BIK"),
    ("chemistry set", "CHM"),
    ("kite", "KIT"),
    ("puppy", "PUP"),
]

NICE_LIST = {"Ada": 92, "Bo": 50, "Cy": 31}

LETTER = {
    "letterId": "L-0042",
    "child": "Ada",
    "text": "Dear Santa, I would like a Bicycle, a Chemistry Set and a puppy. Love, Ada",
}

wfr = wf.WorkflowRuntime()


@wfr.workflow(name="process-letter")
def process_letter(ctx: wf.DaprWorkflowContext, letter: dict):
    wishes = yield ctx.call_activity(extract_wishes, input=letter)

    scored = yield ctx.call_activity(
        check_nice_list, input={"child": letter["child"], "wishes": wishes}
    )

    gift = yield ctx.call_activity(
        assign_gift,
        input={
            "letterId": letter["letterId"],
            "wishes": scored["wishes"],
            "niceScore": scored["niceScore"],
        },
    )

    return {
        "letterId": letter["letterId"],
        "child": letter["child"],
        "wishes": scored["wishes"],
        "niceScore": scored["niceScore"],
        "giftCode": gift["giftCode"],
    }


@wfr.activity(name="extract-wishes")
def extract_wishes(ctx: wf.WorkflowActivityContext, letter: dict) -> list[str]:
    text = letter["text"].lower()
    return [code for keyword, code in CATALOGUE if keyword in text]


@wfr.activity(name="check-nice-list")
def check_nice_list(ctx: wf.WorkflowActivityContext, data: dict) -> dict:
    return {"wishes": data["wishes"], "niceScore": NICE_LIST[data["child"]]}


@wfr.activity(name="assign-gift")
def assign_gift(ctx: wf.WorkflowActivityContext, data: dict) -> dict:
    digits = "".join(re.findall(r"\d", data["letterId"]))
    if data["niceScore"] >= 70:
        code = f"GIFT-{data['wishes'][0]}-{digits}"
    else:
        code = f"COAL-{digits}"
    return {"giftCode": code}


def main():
    wfr.start()
    time.sleep(2)  # let the runtime connect to the sidecar

    client = wf.DaprWorkflowClient()
    instance_id = client.schedule_new_workflow(process_letter, input=LETTER)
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
