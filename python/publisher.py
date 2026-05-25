"""Publish JSON messages to the AMPS topic 'kt-test'.

Usage:
    python publisher.py                # publish 5 messages, then exit
    python publisher.py --count 100    # publish 100 messages
    python publisher.py --interval 0.5 # half a second between messages
"""

import argparse
import json
import time
from datetime import datetime, timezone

import AMPS

URI = "tcp://127.0.0.1:9007/amps/json"
TOPIC = "kt-test"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=5)
    ap.add_argument("--interval", type=float, default=1.0)
    args = ap.parse_args()

    client = AMPS.Client("kt-publisher")
    try:
        client.connect(URI)
        client.logon()
        print(f"Connected to {URI}, publishing {args.count} message(s) to '{TOPIC}'")

        for i in range(1, args.count + 1):
            payload = {
                "id": i,
                "ts": datetime.now(timezone.utc).isoformat(),
                "value": f"hello-{i}",
            }
            client.publish(TOPIC, json.dumps(payload))
            print(f"  -> published id={i}")
            if i < args.count:
                time.sleep(args.interval)

        client.publish_flush()
        print("Done.")
    finally:
        client.close()


if __name__ == "__main__":
    main()
