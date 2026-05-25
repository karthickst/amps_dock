"""Test Pack 1: 1 publisher -> 1 subscriber, throughput + latency.

Default: 100,000 messages of 1024 bytes on topic 'bench1'.

Usage:
    python bench_pack1.py
    python bench_pack1.py --count 500000 --size 1024 --warmup 10000
"""

from __future__ import annotations

import argparse
import threading
import time

import AMPS

from bench_common import AMPS_URI, build_payload, now_ns, stamp, summarize


TOPIC = "bench1"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=100_000)
    ap.add_argument("--size", type=int, default=1024)
    ap.add_argument("--warmup", type=int, default=2_000,
                    help="warmup messages excluded from stats")
    ap.add_argument("--rate", type=float, default=0.0,
                    help="if > 0, pace the publisher at this msg/sec for clean "
                         "latency measurement (default: blast mode = saturate)")
    args = ap.parse_args()

    total = args.count + args.warmup
    payload_template = build_payload({"p": 0, "seq": 0}, target_bytes=args.size)
    actual_size = len(payload_template)

    print(f"Pack 1: 1 pub -> 1 sub, topic={TOPIC}, count={args.count} "
          f"(+{args.warmup} warmup), size={actual_size}B")

    received = 0
    latencies_ns = [0] * args.count  # preallocated
    done = threading.Event()
    start_ts = None
    end_ts = None
    warmup = args.warmup

    def on_msg(message: AMPS.Message) -> None:
        nonlocal received, start_ts, end_ts
        recv_ns = now_ns()
        cmd = message.get_command()
        if cmd in ("group_begin", "group_end"):
            return
        data = message.get_data()
        # Parse just the "ts":<int> field manually for speed.
        i = data.find('"ts":') + 5
        j = data.find(',', i)
        pub_ns = int(data[i:j])

        if received >= warmup:
            idx = received - warmup
            if idx == 0:
                start_ts = pub_ns
            latencies_ns[idx] = recv_ns - pub_ns
            end_ts = recv_ns
            if idx + 1 == args.count:
                done.set()
        received += 1

    sub = AMPS.Client("pack1-sub")
    sub.connect(AMPS_URI)
    sub.logon()
    sub.subscribe(on_msg, TOPIC)
    print("subscriber ready")

    pub = AMPS.Client("pack1-pub")
    pub.connect(AMPS_URI)
    pub.logon()

    print(f"publishing {total} messages..."
          + (f" (paced {args.rate:,.0f}/s)" if args.rate else " (blast)"))
    pub_start_wall = time.time()
    if args.rate > 0:
        interval = 1.0 / args.rate
        next_t = time.perf_counter()
        for n in range(total):
            msg = stamp(payload_template, now_ns())
            pub.publish(TOPIC, msg)
            next_t += interval
            slack = next_t - time.perf_counter()
            if slack > 0:
                time.sleep(slack)
    else:
        for n in range(total):
            msg = stamp(payload_template, now_ns())
            pub.publish(TOPIC, msg)
    pub.publish_flush()
    pub_end_wall = time.time()
    print(f"publish loop done in {pub_end_wall - pub_start_wall:.2f}s "
          f"({total / (pub_end_wall - pub_start_wall):,.0f} msg/s push rate)")

    if not done.wait(timeout=60.0):
        print(f"WARNING: timed out waiting for messages (got {received}/{total})")

    duration_s = (end_ts - start_ts) / 1e9 if end_ts and start_ts else (pub_end_wall - pub_start_wall)
    samples = latencies_ns[:max(0, received - warmup)]
    stats = summarize(samples, len(samples), len(samples) * actual_size, duration_s)

    print()
    print("=" * 70)
    print(f"Pack 1 results ({stats.count:,} measured msgs, "
          f"{actual_size}B each)")
    print("=" * 70)
    print(f"  throughput : {stats.msgs_per_sec:>12,.0f} msg/s   "
          f"{stats.mb_per_sec:>8,.1f} MB/s")
    print(f"  latency us : mean={stats.mean_us:>8,.1f}  "
          f"p50={stats.p50_us:>8,.1f}  p95={stats.p95_us:>8,.1f}  "
          f"p99={stats.p99_us:>8,.1f}  p99.9={stats.p999_us:>8,.1f}  "
          f"max={stats.max_us:>8,.1f}")
    print()

    pub.close()
    sub.close()


if __name__ == "__main__":
    main()
