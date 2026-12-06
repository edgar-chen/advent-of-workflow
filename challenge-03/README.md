# Challenge 03: The Nice List Terminal

External event raced against a durable timer with Dapr Workflow (Python).
`score-conduct` scores the deeds; a grey-band score waits for a `verdict` event
(`wait_for_external_event`) raced against a 30 s `create_timer` via `when_any`.

```sh
dapr run --app-id nice-list -- uv run python app.py
```

The app starts two instances: run A gets `{"verdict": "naughty"}` raised after 5 s,
run B gets nothing and times out. To raise the event by hand instead:

```sh
dapr workflow raise-event <instance-id>/verdict --app-id nice-list --input '{"verdict":"naughty"}'
```

Expected: score 50, band grey. Run A: naughty / operator / giftBudget 0. Run B: nice / timeout / giftBudget 100.
