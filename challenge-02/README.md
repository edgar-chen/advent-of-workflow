# Challenge 02: Assembly Bay Seven

Fan-out / fan-in with Dapr Workflow (Python): one `manufacture` activity per toy, scheduled together and awaited with `when_all`.

```sh
dapr run --app-id assembly-bay -- uv run python app.py
```

Expected output: 6 toys, 5 built, `YOYO` defective, `totalWeightGrams` 5000.
