# AMPS Test Pack Runner

Web UI + REST API for designing message payloads, running test packs against
any AMPS server, and reviewing results.

## Quick start

```bash
cd test_packs
./run.sh              # creates venv, installs deps, starts server
# then open http://127.0.0.1:5050
```

Or manually:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python app.py
```

Set `HOST` / `PORT` env vars to override:

```bash
HOST=0.0.0.0 PORT=8080 python app.py
```

## The four-tab flow

1. **Setup** — point at an AMPS URI and test the connection. The URI you set here
   is used for every test in this session.
2. **Payload** — design the JSON body. Pick from presets or add custom fields.
   Live preview shows the rendered message and its exact byte size.
3. **Run Test** — pick a pack (Pack 1, Pack 2, or Custom), configure params,
   hit start. Live progress streams in via SSE.
4. **Results** — table of every run from this session. Click a row to see the
   full JSON. Export the whole batch.

## Test packs

| Pack | Shape | Notes |
| ---- | ----- | ----- |
| **Pack 1** | 1 pub → 1 sub, N messages | Pure single-stream throughput + latency. Use `--rate 0` (blast) or paced. |
| **Pack 2** | M pubs → N subs, fan-out | Pick `filter` / `sow` / `per-topic` routing mode. Each sub gets messages where `/p = its_index`. |
| **Custom** | 1 pub → 1 sub, your topic | Hand-pick the topic and optional content filter. Useful for ad-hoc exploration. |

## Scale limits

This UI runs all tests **in-process** using threading. For modest workloads
(up to ~500 subs, 200 pubs) it's perfect. For full-scale benchmarks (10k+
subscribers, 3k+ publishers), use the standalone CLI scripts in
`../python/bench_pack1.py` and `bench_pack2.py` which use multiprocessing.

The UI will warn if you exceed in-process caps and silently clamp.

## API endpoints

| Method | Endpoint                          | Purpose                              |
| ------ | --------------------------------- | ------------------------------------ |
| POST   | `/api/connection/test`            | Test AMPS connectivity               |
| POST   | `/api/payload/preview`            | Render a payload, return exact size  |
| POST   | `/api/test/start`                 | Start a test (returns run id)        |
| GET    | `/api/test/<id>`                  | Snapshot of a single run             |
| GET    | `/api/test/<id>/stream`           | SSE stream of live events            |
| POST   | `/api/test/<id>/stop`             | Request stop                         |
| GET    | `/api/tests`                      | List all runs (most-recent first)    |
| DELETE | `/api/tests`                      | Clear finished runs                  |

The API is plain JSON; you can drive it from `curl`, scripts, or CI for
unattended runs:

```bash
curl -X POST http://localhost:5050/api/test/start \
  -H 'Content-Type: application/json' \
  -d '{"pack":"pack1","config":{"uri":"tcp://127.0.0.1:9007/amps/json","count":50000,"size":1024,"rate":10000}}'
```

## File layout

| File              | Purpose                                              |
| ----------------- | ---------------------------------------------------- |
| `app.py`          | Flask app: REST + SSE + serves UI                    |
| `runner.py`       | Test execution engine (pack1 / pack2 / custom)       |
| `ui.html`         | Single-file UI: tabs, payload designer, live stats   |
| `requirements.txt`| Flask + AMPS-Python-Client                           |
| `run.sh`          | Convenience launcher                                 |
