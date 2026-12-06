# Challenge 01: The Pneumatic Letter Tube

Task chaining with Dapr Workflow (Python): `extract-wishes` → `check-nice-list` → `assign-gift`.

```sh
dapr run --app-id letter-tube -- uv run python app.py
```

Expected output: `niceScore` 92, gift code `GIFT-BIK-0042`.
