"""Subscribe to AMPS topic 'kt-test' and print each message.

By default uses `sow_and_subscribe` so you receive the current SOW
contents on startup, followed by every new publish.

Usage:
    python subscriber.py                       # SOW + live, run until Ctrl+C
    python subscriber.py --mode subscribe      # live only, no SOW replay
    python subscriber.py --filter "/id > 3"    # server-side content filter
"""

import argparse
import signal
import sys
import threading

import AMPS

URI = "tcp://127.0.0.1:9007/amps/json"
TOPIC = "kt-test"


def make_handler(stop: threading.Event):
    def on_message(message: AMPS.Message) -> None:
        cmd = message.get_command()
        if cmd == "group_begin":
            print("[SOW replay begin]")
            return
        if cmd == "group_end":
            print("[SOW replay end — now listening for live publishes]")
            return
        print(f"  <- {message.get_data()}")
    return on_message


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["sow_and_subscribe", "subscribe"],
                    default="sow_and_subscribe")
    ap.add_argument("--filter", default=None,
                    help="optional AMPS content filter, e.g. \"/id > 3\"")
    args = ap.parse_args()

    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    client = AMPS.Client("kt-subscriber")
    client.connect(URI)
    client.logon()
    print(f"Connected to {URI}, subscribing to '{TOPIC}' ({args.mode})")

    handler = make_handler(stop)
    if args.mode == "sow_and_subscribe":
        client.sow_and_subscribe(handler, TOPIC, filter=args.filter or "")
    else:
        client.subscribe(handler, TOPIC, filter=args.filter or "")

    try:
        while not stop.wait(1.0):
            pass
    finally:
        print("\nDisconnecting.")
        client.close()


if __name__ == "__main__":
    main()
