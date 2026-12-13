# Challenge 07: Sleigh Bay Rollback

Saga / compensation + task chaining + activity retry policies in Dapr Workflow (Python).

- Four reservations run in sequence, each scheduled with a `wf.RetryPolicy`
  (max 3 attempts, first retry 1 s, backoff ×2, max interval 5 s):
  `reserve-stock` → `reserve-wrapping-line` → `reserve-sleigh-bay` → `assign-pilot`.
- `assign-pilot` fails on every attempt when `pilotAvailable` is false. The workflow catches
  `TaskFailedError` only after the runtime has exhausted the retries, then runs the release
  activity of every completed step in reverse order (`release-sleigh-bay` → `release-wrapping-line`
  → `release-stock`) and returns a result with `status: "compensated"`.

```sh
dapr run --app-id sleigh-run -- uv run python app.py
```

Expected: failed step `assign-pilot`, `compensationsRun` 3.
