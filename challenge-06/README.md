# Challenge 06: Vacuum Tube Failure

Activity retry policies + fan-out/fan-in + Dapr state store, in Dapr Workflow (Python).

- `test-tube` is fanned out once per tube and scheduled with a `wf.RetryPolicy`
  (max 5 attempts, first retry 1 s, backoff ×2, max interval 10 s). It fails its first
  `failFirst` attempts; the attempt count is kept in the `statestore` component via
  `DaprClient.get_state` / `save_state`, keyed `<instance id>:<tube id>`.
- `order-replacement` is called with no retry policy and raises the SDK's
  `NonRetryableError("supplier closed")`; the workflow catches `TaskFailedError`
  and records it in the report.

```sh
dapr run --app-id tube-bank -- uv run python app.py
```

Expected: `totalAttempts` 11, `wornCount` 3 (T1, T3, T5), replacement failed: `supplier closed`.
