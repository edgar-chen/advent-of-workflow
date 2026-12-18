# Challenge 08: Mission Control

Async HTTP API + workflow management API + child workflows + durable timers + external events
in Dapr Workflow (Python, FastAPI).

- Workflow `launch-sequence` runs each stage as the child workflow `launch-stage`, one after
  another, with a durable timer of `holdSeconds` between stages. After the last stage it waits
  for the `go-no-go` external event. On `go` it runs the `ignite` stage as a child workflow and
  finishes `launched`; on `no-go` it finishes `scrubbed`.
- The workflow sets a custom status (`holding 30s before …`, `awaiting go-no-go`, `launched`)
  so the status endpoint shows where the sequence is.

## HTTP API (port 8000)

| Method | Path | Calls |
|---|---|---|
| POST | `/launches` | `schedule_new_workflow`, returns 202 with `instanceId` + `statusUrl` straight away |
| GET | `/launches/{id}` | `get_workflow_state` |
| POST | `/launches/{id}/pause` | `pause_workflow` (suspend) |
| POST | `/launches/{id}/resume` | `resume_workflow` |
| POST | `/launches/{id}/terminate` | `terminate_workflow` |
| POST | `/launches/{id}/go-no-go` | `raise_workflow_event("go-no-go", {"decision": …})` |
| GET | `/launches/{id}/history` | `get_workflow_history`, to pick a rerun event ID |
| POST | `/launches/{id}/rerun` | `rerun_workflow_from_event(id, eventId, new_instance_id=…)` |
| DELETE | `/launches/{id}` | `purge_workflow` |

```sh
dapr run --app-id mission-control -- uv run python app.py

curl -XPOST localhost:8000/launches -H 'content-type: application/json' \
  -d '{"missionId":"XMAS-26","stages":["fuel","align-gyros","warm-engines"],"holdSeconds":30}'
curl -XPOST localhost:8000/launches/<id>/pause
curl -XPOST localhost:8000/launches/<id>/resume
curl -XPOST localhost:8000/launches/<id>/go-no-go -H 'content-type: application/json' -d '{"decision":"go"}'
curl -XPOST localhost:8000/launches/<id>/rerun -H 'content-type: application/json' -d '{"eventId":7}'
curl -XDELETE localhost:8000/launches/<id>
```

Expected: `status` `launched`, `stagesCompleted` 4 (three stages + `ignite`), for the run and the rerun.
