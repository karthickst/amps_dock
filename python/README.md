# AMPS pub/sub demo (Python)

Tested against the AMPS container in this repo (`docker compose up -d`).

## Setup

```
cd python
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Run

Terminal A (subscriber — get current SOW state, then live updates):

```
python subscriber.py
```

Terminal B (publisher — send 5 messages, one per second):

```
python publisher.py
# or: python publisher.py --count 20 --interval 0.2
```

## What's happening

- Messages are JSON, e.g. `{"id": 1, "ts": "...", "value": "hello-1"}`.
- The AMPS server has `kt-test` configured as a **SOW topic** keyed on `/id`,
  so re-publishing with the same `id` *updates* the row, not appends.
- The subscriber uses `sow_and_subscribe`, so on startup you get a snapshot
  of every current `id` (bracketed by `group_begin` / `group_end`), then
  every subsequent publish in real time.
- Try `python subscriber.py --filter "/id > 3"` to see server-side content
  filtering in action.

## Inspect via the admin UI

http://localhost:8085 — Galvanometer lets you browse the `kt-test` SOW
and run SQL-style queries.
