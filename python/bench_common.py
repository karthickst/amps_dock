"""Helpers shared by bench_pack1 and bench_pack2."""

from __future__ import annotations

import json
import math
import time
from dataclasses import dataclass, field
from typing import Iterable, List


# Single source of truth for the AMPS endpoint
AMPS_URI = "tcp://127.0.0.1:9007/amps/json"


@dataclass
class Stats:
    """Latency + throughput tally, computed from raw nanosecond samples."""
    count: int = 0
    total_bytes: int = 0
    duration_s: float = 0.0
    p50_us: float = 0.0
    p95_us: float = 0.0
    p99_us: float = 0.0
    p999_us: float = 0.0
    max_us: float = 0.0
    mean_us: float = 0.0

    @property
    def msgs_per_sec(self) -> float:
        return self.count / self.duration_s if self.duration_s > 0 else 0.0

    @property
    def mb_per_sec(self) -> float:
        return (self.total_bytes / 1_048_576) / self.duration_s if self.duration_s > 0 else 0.0


def summarize(latencies_ns: Iterable[int], count: int, total_bytes: int,
              duration_s: float) -> Stats:
    samples: List[int] = sorted(latencies_ns)
    if not samples:
        return Stats(count=count, total_bytes=total_bytes, duration_s=duration_s)

    def pct(p: float) -> float:
        idx = min(len(samples) - 1, max(0, math.ceil(p * len(samples)) - 1))
        return samples[idx] / 1000.0

    return Stats(
        count=count,
        total_bytes=total_bytes,
        duration_s=duration_s,
        p50_us=pct(0.50),
        p95_us=pct(0.95),
        p99_us=pct(0.99),
        p999_us=pct(0.999),
        max_us=samples[-1] / 1000.0,
        mean_us=(sum(samples) / len(samples)) / 1000.0,
    )


def build_payload(extra_fields: dict, target_bytes: int = 1024) -> str:
    """Build a JSON payload padded with a 'd' filler so len(json) == target_bytes.

    The publisher will overwrite the 'ts' field at publish time. We size with
    a placeholder ts so the final length lands on target_bytes.
    """
    base = {"ts": 0} | extra_fields
    base["d"] = ""
    skeleton = json.dumps(base, separators=(",", ":"))
    padding = max(0, target_bytes - len(skeleton))
    base["d"] = "x" * padding
    out = json.dumps(base, separators=(",", ":"))
    # Trim or pad to exact size (length can shift by ~1 char if pad changed digit count).
    if len(out) > target_bytes:
        base["d"] = "x" * (padding - (len(out) - target_bytes))
        out = json.dumps(base, separators=(",", ":"))
    elif len(out) < target_bytes:
        base["d"] = "x" * (padding + (target_bytes - len(out)))
        out = json.dumps(base, separators=(",", ":"))
    return out


def stamp(payload: str, ts_ns: int) -> str:
    """Replace the leading '"ts":0' (or similar) with the actual publish ts.

    Cheaper than re-serializing JSON for every publish.
    """
    # Build by string replacement on the *first* occurrence of "ts":...
    i = payload.find('"ts":')
    j = payload.find(',', i)
    new_field = f'"ts":{ts_ns}'
    # If the new field is shorter, pad with spaces inside the JSON value (legal whitespace).
    old_len = j - i
    if len(new_field) < old_len:
        new_field = new_field + " " * (old_len - len(new_field))
    elif len(new_field) > old_len:
        # Borrow chars from the 'd' filler: replace one 'x' per extra char.
        diff = len(new_field) - old_len
        d_idx = payload.find('"d":"', j) + 5
        return payload[:i] + new_field + payload[j:d_idx] + payload[d_idx + diff:]
    return payload[:i] + new_field + payload[j:]


def now_ns() -> int:
    return time.time_ns()
