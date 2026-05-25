"""Test pack execution engine.

Each TestRun is a single test execution against an AMPS server. Runs publish
progress events to an in-memory queue that the Flask app streams via SSE.

Scale guidance: this module runs in-process (threads, not multiprocessing) and
is sized for *modest* loads — up to ~500 subscribers, a few hundred publishers.
For full-scale benchmarks (10k+ subscribers) use the CLI scripts under
../python/bench_pack*.py which use multiprocessing.
"""

from __future__ import annotations

import json
import math
import queue
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import AMPS


# ---------- payload helpers ----------

def build_payload(fields: Dict[str, Any], target_size: int) -> str:
    """Build a JSON payload padded so len == target_size.

    The 'ts' field is always present (overwritten at publish time).
    The 'p' field is always present (overwritten at publish time for routing).
    'd' is the filler that absorbs the difference to hit target_size.
    """
    base = {"ts": 0, "p": 0}
    for k, v in fields.items():
        if k in ("ts", "p", "d"):
            continue
        base[k] = v
    base["d"] = ""
    skeleton = json.dumps(base, separators=(",", ":"))
    pad = max(0, target_size - len(skeleton))
    base["d"] = "x" * pad
    out = json.dumps(base, separators=(",", ":"))
    # Trim/pad to exact size (digit-count shifts can offset by ±1 char)
    while len(out) != target_size and pad >= 0:
        diff = target_size - len(out)
        pad = max(0, pad + diff)
        base["d"] = "x" * pad
        out = json.dumps(base, separators=(",", ":"))
        if diff == 0:
            break
        if pad == 0 and diff < 0:
            break
    return out


def stamp(payload: str, ts_ns: int) -> str:
    """Replace the leading '"ts":N' with the actual publish ns timestamp.

    Preserves total length by stealing/donating chars from the 'd' filler.
    """
    i = payload.find('"ts":')
    j = payload.find(',', i)
    new_field = f'"ts":{ts_ns}'
    old_len = j - i
    if len(new_field) == old_len:
        return payload[:i] + new_field + payload[j:]
    if len(new_field) < old_len:
        new_field = new_field + " " * (old_len - len(new_field))
        return payload[:i] + new_field + payload[j:]
    # new_field longer: shrink the 'd' filler
    diff = len(new_field) - old_len
    d_idx = payload.find('"d":"', j) + 5
    return payload[:i] + new_field + payload[j:d_idx] + payload[d_idx + diff:]


def with_partition(payload: str, k: int) -> str:
    """Set the /p field to k while preserving payload length."""
    i = payload.find('"p":') + 4
    j = payload.find(',', i)
    new = str(k)
    old_len = j - i
    if len(new) == old_len:
        return payload[:i] + new + payload[j:]
    if len(new) < old_len:
        new = new + " " * (old_len - len(new))
        return payload[:i] + new + payload[j:]
    diff = len(new) - old_len
    d_idx = payload.find('"d":"', j) + 5
    return payload[:i] + new + payload[j:d_idx] + payload[d_idx + diff:]


def parse_ts(data: str) -> Optional[int]:
    i = data.find('"ts":')
    if i < 0:
        return None
    i += 5
    j = data.find(',', i)
    if j < 0:
        return None
    try:
        return int(data[i:j].strip())
    except ValueError:
        return None


def summarize(latencies_ns: List[int], count: int, total_bytes: int,
              duration_s: float) -> dict:
    samples = sorted(latencies_ns)
    if not samples:
        return {
            "count": count,
            "total_bytes": total_bytes,
            "duration_s": round(duration_s, 3),
            "throughput_msgs_per_s": count / duration_s if duration_s > 0 else 0,
            "throughput_mb_per_s": (total_bytes / 1_048_576) / duration_s if duration_s > 0 else 0,
        }

    def pct(p: float) -> float:
        idx = min(len(samples) - 1, max(0, math.ceil(p * len(samples)) - 1))
        return samples[idx] / 1000.0

    return {
        "count": count,
        "total_bytes": total_bytes,
        "duration_s": round(duration_s, 3),
        "throughput_msgs_per_s": round(count / duration_s, 1) if duration_s > 0 else 0,
        "throughput_mb_per_s": round((total_bytes / 1_048_576) / duration_s, 2) if duration_s > 0 else 0,
        "lat_mean_us": round(sum(samples) / len(samples) / 1000, 1),
        "lat_p50_us":  round(pct(0.50), 1),
        "lat_p95_us":  round(pct(0.95), 1),
        "lat_p99_us":  round(pct(0.99), 1),
        "lat_p999_us": round(pct(0.999), 1),
        "lat_max_us":  round(samples[-1] / 1000, 1),
    }


# ---------- run state ----------

@dataclass
class TestRun:
    id: str
    pack: str
    config: dict
    status: str = "pending"
    started_at: Optional[float] = None
    ended_at: Optional[float] = None
    results: Optional[dict] = None
    error: Optional[str] = None
    events: queue.Queue = field(default_factory=queue.Queue)
    stop_flag: threading.Event = field(default_factory=threading.Event)
    thread: Optional[threading.Thread] = None

    def emit(self, kind: str, **data) -> None:
        evt = {"t": time.time(), "kind": kind, **data}
        self.events.put(evt)


# ---------- pack 1: single stream ----------

def run_pack1(run: TestRun) -> None:
    cfg = run.config
    uri    = cfg.get("uri", "tcp://127.0.0.1:9007/amps/json")
    topic  = cfg.get("topic", "bench1_ui")
    count  = int(cfg.get("count", 10_000))
    size   = int(cfg.get("size", 1024))
    rate   = float(cfg.get("rate", 0))
    warmup = int(cfg.get("warmup", max(50, count // 50)))
    fields = cfg.get("payload_fields", {})

    total = count + warmup
    payload_template = build_payload(fields, size)
    actual_size = len(payload_template)

    run.emit("info", message=f"Topic={topic} count={count} size={actual_size}B rate={rate or 'blast'}")

    state = {
        "received": 0,
        "latencies": [],
        "last_emit": 0.0,
        "first_pub_ns": None,
        "last_recv_ns": None,
    }
    done = threading.Event()

    def on_msg(message):
        if run.stop_flag.is_set():
            return
        recv_ns = time.time_ns()
        data = message.get_data()
        pub_ns = parse_ts(data)
        if pub_ns is None:
            return
        state["received"] += 1
        if state["received"] > warmup:
            idx = state["received"] - warmup
            if idx == 1:
                state["first_pub_ns"] = pub_ns
            state["latencies"].append(recv_ns - pub_ns)
            state["last_recv_ns"] = recv_ns
            now = time.time()
            if now - state["last_emit"] > 0.1:
                state["last_emit"] = now
                run.emit("progress",
                         received=idx, target=count,
                         progress=idx / count,
                         latest_lat_us=(recv_ns - pub_ns) / 1000)
            if idx == count:
                done.set()

    sub = AMPS.Client(f"pack1-sub-{run.id}")
    sub.connect(uri); sub.logon()
    sub.subscribe(on_msg, topic)
    run.emit("info", message="Subscriber connected")

    pub = AMPS.Client(f"pack1-pub-{run.id}")
    pub.connect(uri); pub.logon()
    run.emit("info", message="Publisher connected; starting publish loop")

    pub_start = time.time()
    if rate > 0:
        interval = 1.0 / rate
        next_t = time.perf_counter()
        for n in range(total):
            if run.stop_flag.is_set():
                break
            pub.publish(topic, stamp(payload_template, time.time_ns()))
            next_t += interval
            slack = next_t - time.perf_counter()
            if slack > 0:
                time.sleep(slack)
    else:
        for n in range(total):
            if run.stop_flag.is_set():
                break
            pub.publish(topic, stamp(payload_template, time.time_ns()))
            if (n + 1) % 500 == 0:
                pub.publish_flush()
    pub.publish_flush()
    pub_end = time.time()
    run.emit("info", message=f"Publish complete in {pub_end - pub_start:.2f}s; draining...")

    if not done.wait(timeout=30):
        run.emit("warn", message=f"Drain timeout. Received {state['received']}/{total}")

    samples = state["latencies"]
    if samples and state["first_pub_ns"] and state["last_recv_ns"]:
        duration = (state["last_recv_ns"] - state["first_pub_ns"]) / 1e9
    else:
        duration = pub_end - pub_start

    run.results = summarize(samples, len(samples), len(samples) * actual_size, duration)
    run.results.update({
        "pack": "pack1",
        "topic": topic,
        "msg_size": actual_size,
        "target_count": count,
        "rate_requested": rate,
        "warmup": warmup,
    })

    try: pub.close()
    except: pass
    try: sub.close()
    except: pass


# ---------- pack 2: multi-sub with routing mode ----------

def run_pack2(run: TestRun) -> None:
    cfg = run.config
    uri          = cfg.get("uri", "tcp://127.0.0.1:9007/amps/json")
    mode         = cfg.get("mode", "filter")  # filter|sow|per-topic
    num_subs     = int(cfg.get("subs", 100))
    num_pubs     = int(cfg.get("pubs", 10))
    msgs_per_pub = int(cfg.get("msgs_per_pub", 100))
    size         = int(cfg.get("size", 1024))
    pub_rate     = float(cfg.get("pub_rate", 0))
    fields       = cfg.get("payload_fields", {})

    MAX_SUBS_IN_PROCESS = int(cfg.get("max_subs_in_process", 500))
    MAX_PUBS_IN_PROCESS = int(cfg.get("max_pubs_in_process", 200))
    if num_subs > MAX_SUBS_IN_PROCESS:
        run.emit("warn", message=(
            f"Capping subs at {MAX_SUBS_IN_PROCESS} for in-process run. "
            f"For larger scales use ../python/bench_pack2.py CLI (multiprocessing)."))
        num_subs = MAX_SUBS_IN_PROCESS
    if num_pubs > MAX_PUBS_IN_PROCESS:
        run.emit("warn", message=f"Capping pubs at {MAX_PUBS_IN_PROCESS} for in-process run.")
        num_pubs = MAX_PUBS_IN_PROCESS

    base_topic = {"filter": "bench2_ui", "sow": "bench2_sow", "per-topic": "bench2_pt"}[mode]

    def topic_for(k: int) -> str:
        return f"{base_topic}_{k}" if mode == "per-topic" else base_topic

    sub_state = {"received": 0, "total_bytes": 0, "latencies": []}
    sub_lock = threading.Lock()

    def on_msg(message):
        if run.stop_flag.is_set():
            return
        cmd = message.get_command()
        if cmd in ("group_begin", "group_end"):
            return
        recv_ns = time.time_ns()
        data = message.get_data()
        pub_ns = parse_ts(data)
        if pub_ns is None:
            return
        with sub_lock:
            sub_state["received"] += 1
            sub_state["total_bytes"] += len(data)
            sub_state["latencies"].append(recv_ns - pub_ns)

    # ----- spin up subscribers -----
    run.emit("info", message=f"Mode={mode}, connecting {num_subs} subscribers...")
    sub_clients: List[AMPS.Client] = []
    for k in range(num_subs):
        if run.stop_flag.is_set():
            break
        c = AMPS.Client(f"pack2-sub-{run.id}-{k}")
        c.connect(uri); c.logon()
        if mode == "per-topic":
            c.subscribe(on_msg, topic_for(k))
        else:
            c.subscribe(on_msg, base_topic, filter=f"/p = {k}")
        sub_clients.append(c)
        if (k + 1) % 50 == 0 or k + 1 == num_subs:
            run.emit("subs_progress", connected=k + 1, total=num_subs)

    if run.stop_flag.is_set():
        run.emit("info", message="Stopped during subscriber setup")
        for c in sub_clients:
            try: c.close()
            except: pass
        return

    # Build payload templates per partition
    payload_template = build_payload({**fields, "p": 0}, size)
    actual_size = len(payload_template)
    partition_payloads = {k: with_partition(payload_template, k) for k in range(num_subs)}

    # ----- spin up publishers -----
    run.emit("info", message=f"Subscribers ready. Launching {num_pubs} publishers...")
    pub_state = {"published": 0, "done": 0}
    pub_lock = threading.Lock()
    pub_done_evt = threading.Event()

    def pub_worker(pub_id: int) -> None:
        try:
            c = AMPS.Client(f"pack2-pub-{run.id}-{pub_id}")
            c.connect(uri); c.logon()
            interval = 1.0 / pub_rate if pub_rate > 0 else 0
            next_t = time.perf_counter()
            for n in range(msgs_per_pub):
                if run.stop_flag.is_set():
                    break
                k = (pub_id * 7919 + n) % num_subs
                msg = stamp(partition_payloads[k], time.time_ns())
                c.publish(topic_for(k), msg)
                with pub_lock:
                    pub_state["published"] += 1
                if (n + 1) % 50 == 0:
                    c.publish_flush()
                if interval > 0:
                    next_t += interval
                    slack = next_t - time.perf_counter()
                    if slack > 0:
                        time.sleep(slack)
            c.publish_flush()
            c.close()
        finally:
            with pub_lock:
                pub_state["done"] += 1
                if pub_state["done"] >= num_pubs:
                    pub_done_evt.set()

    threads = []
    for i in range(num_pubs):
        t = threading.Thread(target=pub_worker, args=(i,), daemon=True)
        t.start()
        threads.append(t)

    pub_start = time.time()
    total_msgs = num_pubs * msgs_per_pub

    # ----- monitor progress -----
    while not pub_done_evt.wait(0.2):
        if run.stop_flag.is_set():
            break
        with pub_lock:
            pub_n = pub_state["published"]
        with sub_lock:
            sub_n = sub_state["received"]
        run.emit("progress",
                 published=pub_n, received=sub_n,
                 total=total_msgs,
                 progress=pub_n / total_msgs if total_msgs else 1.0)

    pub_end = time.time()
    run.emit("info", message=f"Publishers done in {pub_end - pub_start:.2f}s; draining for 3s...")

    drain_deadline = time.time() + 3.0
    while time.time() < drain_deadline:
        with sub_lock:
            if sub_state["received"] >= pub_state["published"]:
                break
        time.sleep(0.2)

    # ----- shutdown -----
    for c in sub_clients:
        try: c.close()
        except: pass

    duration = pub_end - pub_start
    samples = sub_state["latencies"]
    run.results = summarize(samples, sub_state["received"], sub_state["total_bytes"], duration)
    run.results.update({
        "pack": "pack2",
        "mode": mode,
        "subs": num_subs,
        "pubs": num_pubs,
        "msgs_per_pub": msgs_per_pub,
        "msg_size": actual_size,
        "published": pub_state["published"],
        "expected": pub_state["published"],
        "delivery_pct": round(sub_state["received"] / pub_state["published"] * 100, 2) if pub_state["published"] else 0,
        "pub_rate_requested": pub_rate,
    })


# ---------- custom: user-defined ----------

def run_custom(run: TestRun) -> None:
    """A single publisher / single subscriber on a user-provided topic.

    Useful for hand-crafted payload + topic explorations.
    """
    cfg = run.config
    uri          = cfg.get("uri", "tcp://127.0.0.1:9007/amps/json")
    topic        = cfg.get("topic", "custom_test")
    count        = int(cfg.get("count", 1_000))
    size         = int(cfg.get("size", 1024))
    rate         = float(cfg.get("rate", 0))
    sub_filter   = cfg.get("filter", "").strip() or None
    fields       = cfg.get("payload_fields", {})

    payload_template = build_payload(fields, size)
    actual_size = len(payload_template)

    state = {"received": 0, "latencies": []}
    done = threading.Event()

    def on_msg(m):
        if run.stop_flag.is_set():
            return
        recv_ns = time.time_ns()
        data = m.get_data()
        pub_ns = parse_ts(data)
        if pub_ns is None:
            return
        state["received"] += 1
        state["latencies"].append(recv_ns - pub_ns)
        if state["received"] >= count:
            done.set()

    sub = AMPS.Client(f"custom-sub-{run.id}")
    sub.connect(uri); sub.logon()
    if sub_filter:
        sub.subscribe(on_msg, topic, filter=sub_filter)
    else:
        sub.subscribe(on_msg, topic)
    run.emit("info", message=f"Subscriber connected to {topic} filter={sub_filter or '(none)'}")

    pub = AMPS.Client(f"custom-pub-{run.id}")
    pub.connect(uri); pub.logon()

    pub_start = time.time()
    if rate > 0:
        interval = 1.0 / rate
        next_t = time.perf_counter()
        for n in range(count):
            if run.stop_flag.is_set():
                break
            pub.publish(topic, stamp(payload_template, time.time_ns()))
            next_t += interval
            slack = next_t - time.perf_counter()
            if slack > 0:
                time.sleep(slack)
    else:
        for n in range(count):
            if run.stop_flag.is_set():
                break
            pub.publish(topic, stamp(payload_template, time.time_ns()))
            if (n + 1) % 200 == 0:
                pub.publish_flush()
                run.emit("progress", published=n + 1, target=count,
                         progress=(n + 1) / count)
    pub.publish_flush()
    pub_end = time.time()

    done.wait(timeout=15)
    duration = pub_end - pub_start
    samples = state["latencies"]
    run.results = summarize(samples, len(samples), len(samples) * actual_size, duration)
    run.results.update({
        "pack": "custom",
        "topic": topic,
        "filter": sub_filter,
        "msg_size": actual_size,
        "target_count": count,
        "rate_requested": rate,
    })

    try: pub.close()
    except: pass
    try: sub.close()
    except: pass


# ---------- entry point ----------

PACK_HANDLERS = {
    "pack1":  run_pack1,
    "pack2":  run_pack2,
    "custom": run_custom,
}


def execute_run(run: TestRun) -> None:
    """Top-level runner. Catches exceptions, manages status transitions."""
    run.started_at = time.time()
    run.status = "running"
    run.emit("status", status="running")
    try:
        handler = PACK_HANDLERS.get(run.pack)
        if handler is None:
            raise ValueError(f"Unknown pack: {run.pack}")
        handler(run)
        if run.stop_flag.is_set():
            run.status = "stopped"
        else:
            run.status = "completed"
    except Exception as e:
        run.status = "error"
        run.error = f"{type(e).__name__}: {e}"
        run.emit("error", message=run.error)
    finally:
        run.ended_at = time.time()
        run.emit("done", status=run.status, results=run.results, error=run.error)


def test_connection(uri: str, timeout_s: float = 5.0) -> dict:
    """Connect, logon, immediately close. Returns OK or the error."""
    try:
        c = AMPS.Client(f"conn-test-{uuid.uuid4().hex[:6]}")
        c.connect(uri)
        c.logon()
        c.close()
        return {"ok": True, "message": "Connected and logged on successfully."}
    except Exception as e:
        return {"ok": False, "message": f"{type(e).__name__}: {e}"}
