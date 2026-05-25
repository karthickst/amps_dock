"""AMPS Test Pack Runner — Flask web app.

Endpoints:
  GET  /                        Serve the UI
  POST /api/connection/test     Test AMPS connectivity
  POST /api/payload/preview     Render a payload, return rendered + size
  POST /api/test/start          Start a new test run (one at a time)
  GET  /api/test/<id>/stream    SSE stream of events from a running test
  GET  /api/test/<id>           Snapshot of a single run
  POST /api/test/<id>/stop      Request stop
  GET  /api/tests               List all runs (most recent first)
  DELETE /api/tests             Clear run history
"""

from __future__ import annotations

import json
import os
import threading
import time
import uuid

from flask import Flask, jsonify, request, Response, send_from_directory

import runner


HERE = os.path.dirname(os.path.abspath(__file__))

app = Flask(__name__, static_folder=None)

# Runs are kept in memory. The UI is intended for an interactive session,
# not as a multi-user service.
RUNS: dict[str, runner.TestRun] = {}
RUNS_LOCK = threading.Lock()
CURRENT_RUN_ID: str | None = None  # only allow one run at a time
CURRENT_LOCK = threading.Lock()


# ---------- HTML ----------

@app.route("/")
def index():
    return send_from_directory(HERE, "ui.html")


@app.route("/favicon.ico")
def favicon():
    return ("", 204)


# ---------- connection / payload helpers ----------

@app.post("/api/connection/test")
def api_connection_test():
    body = request.get_json(force=True) or {}
    uri = (body.get("uri") or "tcp://127.0.0.1:9007/amps/json").strip()
    result = runner.test_connection(uri)
    return jsonify({"uri": uri, **result})


@app.post("/api/payload/preview")
def api_payload_preview():
    body = request.get_json(force=True) or {}
    fields = body.get("fields") or {}
    size   = int(body.get("size") or 1024)
    if size < 64:   size = 64
    if size > 65536: size = 65536
    rendered = runner.build_payload(fields, size)
    return jsonify({
        "rendered": rendered,
        "size": len(rendered),
        "fields_used": list(fields.keys()),
    })


# ---------- test runs ----------

def _serialize_run(r: runner.TestRun) -> dict:
    return {
        "id":         r.id,
        "pack":       r.pack,
        "status":     r.status,
        "started_at": r.started_at,
        "ended_at":   r.ended_at,
        "duration_s": round(r.ended_at - r.started_at, 2) if r.started_at and r.ended_at else None,
        "config":     r.config,
        "results":    r.results,
        "error":      r.error,
    }


@app.post("/api/test/start")
def api_test_start():
    global CURRENT_RUN_ID
    body = request.get_json(force=True) or {}
    pack = body.get("pack")
    config = body.get("config") or {}

    if pack not in runner.PACK_HANDLERS:
        return jsonify({"error": f"unknown pack: {pack}"}), 400

    with CURRENT_LOCK:
        if CURRENT_RUN_ID is not None:
            cur = RUNS.get(CURRENT_RUN_ID)
            if cur and cur.status == "running":
                return jsonify({
                    "error": "another run is in progress",
                    "current_id": CURRENT_RUN_ID,
                }), 409
        run_id = uuid.uuid4().hex[:8]
        run = runner.TestRun(id=run_id, pack=pack, config=config)
        with RUNS_LOCK:
            RUNS[run_id] = run
        CURRENT_RUN_ID = run_id

    def runner_thread():
        global CURRENT_RUN_ID
        try:
            runner.execute_run(run)
        finally:
            with CURRENT_LOCK:
                if CURRENT_RUN_ID == run_id:
                    CURRENT_RUN_ID = None

    run.thread = threading.Thread(target=runner_thread, daemon=True)
    run.thread.start()

    return jsonify({"id": run_id, "pack": pack, "status": "running"})


@app.get("/api/test/<run_id>")
def api_test_get(run_id):
    with RUNS_LOCK:
        run = RUNS.get(run_id)
    if not run:
        return jsonify({"error": "not found"}), 404
    return jsonify(_serialize_run(run))


@app.post("/api/test/<run_id>/stop")
def api_test_stop(run_id):
    with RUNS_LOCK:
        run = RUNS.get(run_id)
    if not run:
        return jsonify({"error": "not found"}), 404
    run.stop_flag.set()
    return jsonify({"id": run_id, "status": run.status, "stop_requested": True})


@app.get("/api/test/<run_id>/stream")
def api_test_stream(run_id):
    with RUNS_LOCK:
        run = RUNS.get(run_id)
    if not run:
        return jsonify({"error": "not found"}), 404

    def gen():
        # First: send a snapshot so late subscribers catch up
        snapshot = _serialize_run(run)
        yield f"data: {json.dumps({'kind': 'snapshot', **snapshot})}\n\n"
        # Then: stream queued events
        idle_timeout = 60.0
        last_event = time.time()
        while True:
            try:
                evt = run.events.get(timeout=0.5)
                yield f"data: {json.dumps(evt)}\n\n"
                last_event = time.time()
                if evt.get("kind") == "done":
                    break
            except Exception:
                # heartbeat to keep connection alive
                yield f": keepalive\n\n"
                if run.status not in ("running", "pending"):
                    # send a terminal frame and exit
                    yield f"data: {json.dumps({'kind': 'done', 'status': run.status, 'results': run.results})}\n\n"
                    break
                if time.time() - last_event > idle_timeout:
                    yield f"data: {json.dumps({'kind': 'idle_timeout'})}\n\n"
                    break

    return Response(gen(), mimetype="text/event-stream", headers={
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
    })


@app.get("/api/tests")
def api_tests_list():
    with RUNS_LOCK:
        items = [_serialize_run(r) for r in RUNS.values()]
    items.sort(key=lambda r: r["started_at"] or 0, reverse=True)
    return jsonify({"runs": items})


@app.delete("/api/tests")
def api_tests_clear():
    with RUNS_LOCK:
        # don't delete the running one
        keep = {}
        for rid, r in RUNS.items():
            if r.status == "running":
                keep[rid] = r
        removed = len(RUNS) - len(keep)
        RUNS.clear()
        RUNS.update(keep)
    return jsonify({"removed": removed})


# ---------- main ----------

if __name__ == "__main__":
    host = os.environ.get("HOST", "127.0.0.1")
    port = int(os.environ.get("PORT", "5050"))
    print(f"AMPS Test Pack Runner serving on http://{host}:{port}", flush=True)
    # threaded=True so SSE streams don't block other requests
    app.run(host=host, port=port, threaded=True, debug=False)
