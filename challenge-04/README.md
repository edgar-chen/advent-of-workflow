# Challenge 04: Reindeer Telemetry Array

Monitor pattern with continue-as-new in Dapr Workflow (Python). Each generation runs exactly one cycle:
`read-telemetry` → check thresholds → stop (flight-ready / budget-exhausted), or wait on a
durable timer (`ctx.create_timer`) and `ctx.continue_as_new(...)` with the next cycle and the alerts so far.

```sh
dapr run --app-id reindeer-monitor -- uv run python app.py
```

Expected: `status` flight-ready, `cyclesRun` 4, `alertCount` 2 (cycle 2 heartRate 91, cycle 3 harnessTension 455).
