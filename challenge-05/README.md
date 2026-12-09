# Challenge 05: The District Relay

Child workflows in Dapr Workflow (Python). The parent `plan-delivery` starts one `plan-district`
child workflow per district with `ctx.call_child_workflow` (all at once, awaited with `when_all`).
Each child chains `load-roster` → `allocate-capacity` → `seal-manifest`; the parent builds the
station-wide plan and totals from what the children return.

```sh
dapr run --app-id district-relay -- uv run python app.py
```

Expected: sleigh loads 3 + 2 + 5, `totalSleighLoads` 10, `totalHouseholds` 405.
