"""Test Pack 2: N subscribers (distinct filters) + M publishers, fanout bench.

Target shape: 10,000 subscribers, 3,000 publishers, topic 'bench2'.
Each subscriber filters on "/p = K" where K is its unique partition id.
Publishers cycle through partitions, so every published message matches
exactly one subscriber's filter.

Because spawning 10k AMPS clients from a single Python interpreter is
brutal (one background reader thread per client + GIL), this driver
fans the work across multiple OS processes.

Usage:
    # Smoke test (fast)
    python bench_pack2.py --subs 1000 --pubs 300 --duration 10

    # Full-scale target (heavy; bump host ulimit -n first)
    python bench_pack2.py --subs 10000 --pubs 3000 --duration 30 \
                          --sub-procs 40 --pub-procs 30
"""

from __future__ import annotations

import argparse
import json
import math
import multiprocessing as mp
import os
import signal
import sys
import time
from dataclasses import dataclass
from typing import List

import AMPS

from bench_common import AMPS_URI, build_payload, now_ns, stamp, summarize


# Topic naming per mode:
#   filter    -> ad-hoc topic, subscriber filters on /p
#   sow       -> SOW-keyed topic (declared in config), subscriber filters on /p
#   per-topic -> distinct topic per partition; no filter, AMPS routes by topic
TOPIC_BY_MODE = {
    "filter":    "bench2",
    "sow":       "bench2_sow",
    "per-topic": "bench2_pt",   # actual topic is f"bench2_pt.{k}"
}


def topic_for(mode: str, k: int = 0) -> str:
    if mode == "per-topic":
        # NOTE: AMPS treats subscribe topics as regex by default, so we use
        # underscore (regex-safe) instead of '.' to avoid wildcard fan-out.
        return f"bench2_pt_{k}"
    return TOPIC_BY_MODE[mode]


# --------- subscriber worker ---------

def sub_worker(proc_id: int, partitions: List[int], mode: str, stop_event,
               ready_q: mp.Queue, result_q: mp.Queue) -> None:
    """Open one AMPS client per partition.

    Subscription style per mode:
      filter/sow -> subscribe(TOPIC, filter="/p = K")
      per-topic  -> subscribe(f"bench2_pt.{K}")  (no filter)
    """
    received = 0
    total_bytes = 0
    latencies_ns: List[int] = []

    def make_handler():
        # closures capture nonlocal accumulators
        def on_msg(message: AMPS.Message) -> None:
            nonlocal received, total_bytes
            cmd = message.get_command()
            if cmd in ("group_begin", "group_end"):
                return
            recv_ns = now_ns()
            data = message.get_data()
            i = data.find('"ts":') + 5
            j = data.find(',', i)
            try:
                pub_ns = int(data[i:j])
            except ValueError:
                return
            latencies_ns.append(recv_ns - pub_ns)
            total_bytes += len(data)
            received += 1
        return on_msg

    clients: List[AMPS.Client] = []
    try:
        for k in partitions:
            c = AMPS.Client(f"pack2-sub-{proc_id}-{k}")
            c.connect(AMPS_URI)
            c.logon()
            if mode == "per-topic":
                c.subscribe(make_handler(), topic_for(mode, k))
            else:
                c.subscribe(make_handler(), topic_for(mode),
                            filter=f"/p = {k}")
            clients.append(c)
        ready_q.put(proc_id)
        # Block until parent flips the stop event.
        while not stop_event.wait(0.5):
            pass
    except Exception as e:
        print(f"[sub-proc {proc_id}] error: {e}", file=sys.stderr)
    finally:
        for c in clients:
            try:
                c.close()
            except Exception:
                pass
        result_q.put({
            "proc_id": proc_id,
            "received": received,
            "total_bytes": total_bytes,
            "latencies_ns": latencies_ns,
        })
        # Make sure the queue write reaches the parent before this proc exits.
        result_q.close()
        result_q.join_thread()


# --------- publisher worker ---------

def pub_worker(proc_id: int, n_pubs: int, partitions: List[int],
               total_partitions: int, msgs_per_pub: int, msg_size: int,
               per_pub_rate: float, mode: str,
               go_event, result_q: mp.Queue) -> None:
    """Each publisher rotates through all partitions, sending msgs_per_pub total.

    If per_pub_rate > 0, each Client paces its publishes at that msg/s.
    """
    payload_template = build_payload({"p": 0, "seq": 0}, target_bytes=msg_size)
    actual_size = len(payload_template)

    # Precompute per-partition payload + topic. This drops the per-publish
    # cost from 3 string ops to 1 (just stamp() to write the ts).
    partition_payloads = {k: _with_partition(payload_template, k) for k in partitions}
    partition_topics = {k: topic_for(mode, k) for k in partitions}

    clients: List[AMPS.Client] = []
    try:
        for i in range(n_pubs):
            c = AMPS.Client(f"pack2-pub-{proc_id}-{i}")
            c.connect(AMPS_URI)
            c.logon()
            clients.append(c)
        # Wait for go-signal so all pubs start together.
        go_event.wait()
        t_start = time.time()
        published = 0
        FLUSH_EVERY = 50   # publishes per client between flushes; bounds outbound buffer
        if per_pub_rate > 0:
            interval = 1.0 / per_pub_rate
            next_ts = [time.perf_counter()] * len(clients)
            for n in range(msgs_per_pub):
                for c_idx, c in enumerate(clients):
                    k = partitions[(proc_id * 7919 + c_idx + n) % total_partitions]
                    msg = stamp(partition_payloads[k], now_ns())
                    c.publish(partition_topics[k], msg)
                    published += 1
                    next_ts[c_idx] += interval
                    slack = next_ts[c_idx] - time.perf_counter()
                    if slack > 0:
                        time.sleep(slack)
                if (n + 1) % FLUSH_EVERY == 0:
                    for c in clients:
                        c.publish_flush()
        else:
            for n in range(msgs_per_pub):
                for c_idx, c in enumerate(clients):
                    k = partitions[(proc_id * 7919 + c_idx + n) % total_partitions]
                    msg = stamp(partition_payloads[k], now_ns())
                    c.publish(partition_topics[k], msg)
                    published += 1
                if (n + 1) % FLUSH_EVERY == 0:
                    for c in clients:
                        c.publish_flush()
        for c in clients:
            c.publish_flush()
        t_end = time.time()
        result_q.put({
            "proc_id": proc_id,
            "published": published,
            "duration_s": t_end - t_start,
            "size": actual_size,
        })
    except Exception as e:
        print(f"[pub-proc {proc_id}] error: {e}", file=sys.stderr)
        result_q.put({"proc_id": proc_id, "published": 0, "duration_s": 0,
                      "size": actual_size, "error": str(e)})
    finally:
        for c in clients:
            try:
                c.close()
            except Exception:
                pass


def _with_partition(payload: str, k: int) -> str:
    """Same trick as bench_common.stamp but for the '/p' field, preserving length."""
    i = payload.find('"p":') + 4
    j = payload.find(',', i)
    new = str(k)
    old_len = j - i
    if len(new) < old_len:
        new = new + " " * (old_len - len(new))
    elif len(new) > old_len:
        diff = len(new) - old_len
        d_idx = payload.find('"d":"', j) + 5
        return payload[:i] + new + payload[j:d_idx] + payload[d_idx + diff:]
    return payload[:i] + new + payload[j:]


# --------- orchestrator ---------

def chunk(seq: List[int], n: int) -> List[List[int]]:
    """Split seq into n roughly-equal chunks."""
    if n <= 0:
        return [seq]
    k, m = divmod(len(seq), n)
    return [seq[i * k + min(i, m):(i + 1) * k + min(i + 1, m)] for i in range(n)]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--subs", type=int, default=1000)
    ap.add_argument("--pubs", type=int, default=300)
    ap.add_argument("--sub-procs", type=int, default=10,
                    help="number of subscriber worker processes")
    ap.add_argument("--pub-procs", type=int, default=10,
                    help="number of publisher worker processes")
    ap.add_argument("--msgs-per-pub", type=int, default=200,
                    help="messages each publisher will emit during the test")
    ap.add_argument("--size", type=int, default=1024)
    ap.add_argument("--duration", type=float, default=20.0,
                    help="seconds subscribers stay alive AFTER publishers finish")
    ap.add_argument("--pub-rate", type=float, default=0.0,
                    help="per-publisher rate cap, msg/s (0 = blast). Total "
                         "rate = pub_rate * pubs.")
    ap.add_argument("--mode", choices=list(TOPIC_BY_MODE.keys()),
                    default="filter",
                    help="dispatch mode: filter (default), sow, per-topic")
    args = ap.parse_args()

    print(f"Pack 2 [mode={args.mode}]: {args.subs} subs / {args.pubs} pubs across "
          f"{args.sub_procs} sub-procs + {args.pub_procs} pub-procs, "
          f"size={args.size}B, msgs/pub={args.msgs_per_pub}")
    print(f"Total messages to publish: {args.pubs * args.msgs_per_pub:,}")

    partitions = list(range(args.subs))

    # ----- spin up subscribers and wait until all are ready -----
    sub_chunks = chunk(partitions, args.sub_procs)
    ready_q: mp.Queue = mp.Queue()
    sub_result_q: mp.Queue = mp.Queue()
    stop_event = mp.Event()
    sub_procs = []
    for i, ch in enumerate(sub_chunks):
        p = mp.Process(target=sub_worker,
                       args=(i, ch, args.mode, stop_event, ready_q, sub_result_q),
                       daemon=True)
        p.start()
        sub_procs.append(p)

    print("waiting for all subscriber processes to connect...")
    ready_seen = 0
    deadline = time.time() + 120
    while ready_seen < args.sub_procs and time.time() < deadline:
        try:
            ready_q.get(timeout=5)
            ready_seen += 1
            print(f"  sub-procs ready: {ready_seen}/{args.sub_procs}")
        except Exception:
            print(f"  ... still waiting ({ready_seen}/{args.sub_procs})")
    if ready_seen < args.sub_procs:
        print("ERROR: not all subscriber processes came up. Aborting.")
        for p in sub_procs:
            p.terminate()
        sys.exit(1)
    # let the server settle the subscriptions
    time.sleep(2.0)

    # ----- spin up publishers, hold them on a barrier, then release -----
    pubs_per_proc = chunk(list(range(args.pubs)), args.pub_procs)
    go_event = mp.Event()
    pub_result_q: mp.Queue = mp.Queue()
    pub_procs = []
    for i, batch in enumerate(pubs_per_proc):
        p = mp.Process(target=pub_worker,
                       args=(i, len(batch), partitions, args.subs,
                             args.msgs_per_pub, args.size, args.pub_rate,
                             args.mode, go_event, pub_result_q),
                       daemon=True)
        p.start()
        pub_procs.append(p)

    print("publishers spawned; releasing in 3s...")
    time.sleep(3.0)
    bench_start = time.time()
    go_event.set()

    # ----- wait for publishers to drain -----
    pub_results = []
    for _ in pub_procs:
        pub_results.append(pub_result_q.get())
    bench_pub_end = time.time()
    pub_total = sum(r["published"] for r in pub_results)
    print(f"publishers done: {pub_total:,} messages in "
          f"{bench_pub_end - bench_start:.2f}s "
          f"({pub_total / (bench_pub_end - bench_start):,.0f} msg/s push rate)")

    # ----- give subscribers a moment to drain, then collect -----
    print(f"draining subscribers for {args.duration:.0f}s...")
    time.sleep(args.duration)

    # graceful shutdown: signal subs, then collect their results from the queue
    stop_event.set()
    sub_results = []
    for _ in sub_procs:
        try:
            sub_results.append(sub_result_q.get(timeout=30))
        except Exception as e:
            print(f"  WARN: missed a sub result: {e}", file=sys.stderr)
    for p in sub_procs:
        p.join(timeout=10)
        if p.is_alive():
            p.terminate()

    all_latencies = []
    received_total = 0
    bytes_total = 0
    for r in sub_results:
        all_latencies.extend(r["latencies_ns"])
        received_total += r["received"]
        bytes_total += r["total_bytes"]

    duration_s = bench_pub_end - bench_start
    stats = summarize(all_latencies, received_total, bytes_total, duration_s)

    print()
    print("=" * 78)
    print(f"Pack 2 results")
    print("=" * 78)
    print(f"  published   : {pub_total:>12,} msgs "
          f"in {duration_s:.2f}s ({pub_total / duration_s:,.0f} msg/s)")
    print(f"  received    : {received_total:>12,} msgs "
          f"({stats.msgs_per_sec:,.0f} msg/s, {stats.mb_per_sec:,.1f} MB/s)")
    expected = pub_total  # each msg matches exactly one sub filter
    if expected:
        print(f"  delivery    : {100.0 * received_total / expected:.2f}% of expected ({expected:,})")
    if all_latencies:
        print(f"  latency us  : mean={stats.mean_us:>8,.1f}  "
              f"p50={stats.p50_us:>8,.1f}  p95={stats.p95_us:>8,.1f}  "
              f"p99={stats.p99_us:>8,.1f}  p99.9={stats.p999_us:>8,.1f}  "
              f"max={stats.max_us:>8,.1f}")
    print()


if __name__ == "__main__":
    mp.set_start_method("spawn", force=True)
    main()
