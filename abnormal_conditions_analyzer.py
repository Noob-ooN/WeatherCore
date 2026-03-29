#!/usr/bin/env python3
"""abnormal_conditions_analyzer.py

Analyze WeatherCore behavior under abnormal conditions:
  - high WebSocket client load
  - application-level latency under load
  - connection reliability / disconnect rate
  - optional abrupt fetcher disconnect simulation

Usage examples:
  python abnormal_conditions_analyzer.py --clients 50 --duration 30
  python abnormal_conditions_analyzer.py --mode fetcher_disconnect
"""

import argparse
import asyncio
import collections
import contextlib
import json
import math
import socket
import ssl
import statistics
import struct
import sys
import time

try:
    import websockets
except ImportError as exc:
    print("Missing dependency: websockets. Install with: pip install websockets")
    raise exc

from config import (
    WS_HOST,
    WS_PORT,
    TCP_HOST,
    TCP_PORT,
    DEMO_USERNAME,
    DEMO_PASSWORD,
    CERT_FILE,
    KEY_FILE,
)


DEFAULT_CLIENTS = 50
DEFAULT_DURATION = 30
DEFAULT_PING_INTERVAL = 8
DEFAULT_AUTH_TIMEOUT = 12


class LoadTestStats:
    def __init__(self):
        self.connections_attempted = 0
        self.connections_failed = 0
        self.connections_success = 0
        self.connect_latencies = []
        self.auth_latencies = []
        self.auth_failures = 0
        self.messages_received = 0
        self.message_types = collections.Counter()
        self.pings_sent = 0
        self.pong_latencies = []
        self.pong_missed = 0
        self.connection_errors = collections.Counter()

    def record_receive(self, msg_type: str):
        self.messages_received += 1
        self.message_types[msg_type] += 1

    def record_error(self, exception: Exception):
        self.connection_errors[type(exception).__name__] += 1

    def summary(self):
        return {
            "attempted": self.connections_attempted,
            "failed": self.connections_failed,
            "successful": self.connections_success,
            "connect_mean_ms": mean_ms(self.connect_latencies),
            "auth_mean_ms": mean_ms(self.auth_latencies),
            "messages_received": self.messages_received,
            "message_breakdown": dict(self.message_types),
            "pings_sent": self.pings_sent,
            "pong_mean_ms": mean_ms(self.pong_latencies),
            "pong_loss": self.pong_missed,
            "errors": dict(self.connection_errors),
        }


def mean_ms(values):
    if not values:
        return None
    return statistics.mean(values) * 1000.0


def percentile_ms(values, percentile):
    if not values:
        return None
    values = sorted(values)
    k = (len(values) - 1) * percentile / 100.0
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return values[int(k)] * 1000.0
    d0 = values[int(f)] * (c - k)
    d1 = values[int(c)] * (k - f)
    return (d0 + d1) * 1000.0


def ssl_context_for_wss(insecure: bool):
    ctx = ssl.create_default_context()
    if insecure:
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    return ctx


async def ws_client_loop(client_id: int, uri: str, duration: float, ping_interval: float, stats: LoadTestStats, ssl_context):
    stats.connections_attempted += 1
    connect_start = time.monotonic()
    pending_pings = collections.deque()
    end_time = time.monotonic() + duration

    try:
        async with websockets.connect(
            uri,
            ping_interval=None,
            open_timeout=10,
            max_size=2 ** 20,
            ssl=ssl_context,
        ) as ws:
            stats.connections_success += 1
            stats.connect_latencies.append(time.monotonic() - connect_start)

            await ws.send(json.dumps({"type": "login", "username": DEMO_USERNAME, "password": DEMO_PASSWORD}))
            auth_start = time.monotonic()
            raw = await asyncio.wait_for(ws.recv(), timeout=DEFAULT_AUTH_TIMEOUT)
            auth_latency = time.monotonic() - auth_start
            msg = json.loads(raw)
            if msg.get("type") != "auth_ok":
                stats.auth_failures += 1
                stats.record_receive(msg.get("type", "unknown"))
                return

            stats.auth_latencies.append(auth_latency)
            stats.record_receive("auth_ok")

            await ws.send(json.dumps({"type": "get_status"}))
            await ws.send(json.dumps({"type": "get_log"}))

            recv_task = asyncio.create_task(ws.recv())
            next_ping = time.monotonic() + ping_interval

            while time.monotonic() < end_time:
                timeout = max(0.0, next_ping - time.monotonic())
                done, _ = await asyncio.wait({recv_task}, timeout=timeout)

                if recv_task in done:
                    try:
                        raw = recv_task.result()
                    except Exception as exc:
                        stats.record_error(exc)
                        break

                    try:
                        msg = json.loads(raw)
                    except json.JSONDecodeError:
                        stats.record_receive("invalid_json")
                        recv_task = asyncio.create_task(ws.recv())
                        continue

                    mtype = msg.get("type", "unknown")
                    stats.record_receive(mtype)

                    if mtype == "pong":
                        if pending_pings:
                            sent_at = pending_pings.popleft()
                            stats.pong_latencies.append(time.monotonic() - sent_at)
                        else:
                            stats.pong_missed += 1
                    recv_task = asyncio.create_task(ws.recv())
                    continue

                if time.monotonic() >= next_ping:
                    try:
                        await ws.send(json.dumps({"type": "ping"}))
                        pending_pings.append(time.monotonic())
                        stats.pings_sent += 1
                    except Exception as exc:
                        stats.record_error(exc)
                        break
                    next_ping += ping_interval

            if not recv_task.done():
                recv_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await recv_task

            stats.pong_missed += len(pending_pings)

    except Exception as exc:
        stats.connections_failed += 1
        stats.record_error(exc)


async def run_load_test(args):
    connect_host = args.host or WS_HOST
    if connect_host in ("0.0.0.0", "::", "*"):
        connect_host = "127.0.0.1"

    uri = f"{'wss' if args.wss else 'ws'}://{connect_host}:{WS_PORT}"
    ssl_context = None
    if args.wss:
        ssl_context = ssl_context_for_wss(args.insecure)

    stats = LoadTestStats()
    tasks = [
        asyncio.create_task(ws_client_loop(i + 1, uri, args.duration, args.ping_interval, stats, ssl_context))
        for i in range(args.clients)
    ]
    print(f"Starting load test: {args.clients} clients, {args.duration}s, uri={uri}")
    await asyncio.gather(*tasks)
    print_report(stats, args)


def print_report(stats: LoadTestStats, args):
    summary = stats.summary()
    print("\n=== Abnormal Conditions Load Test Summary ===")
    print(f"Clients attempted: {summary['attempted']}")
    print(f"Clients connected: {summary['successful']}")
    print(f"Clients failed: {summary['failed']}")
    print(f"Average connect latency: {summary['connect_mean_ms']:.1f} ms" if summary['connect_mean_ms'] is not None else "Average connect latency: N/A")
    print(f"Average auth latency: {summary['auth_mean_ms']:.1f} ms" if summary['auth_mean_ms'] is not None else "Average auth latency: N/A")
    print(f"Total server messages received: {summary['messages_received']}")
    print("Message type counts:")
    for mtype, count in summary['message_breakdown'].items():
        print(f"  {mtype}: {count}")
    print(f"Pings sent: {summary['pings_sent']}")
    if summary['pong_mean_ms'] is not None:
        print(f"Average pong latency: {summary['pong_mean_ms']:.1f} ms")
        print(f"P50 pong latency: {percentile_ms(stats.pong_latencies, 50):.1f} ms")
        print(f"P90 pong latency: {percentile_ms(stats.pong_latencies, 90):.1f} ms")
        print(f"P99 pong latency: {percentile_ms(stats.pong_latencies, 99):.1f} ms")
    else:
        print("Pong latency: N/A")
    print(f"Pong messages missed: {summary['pong_loss']}")
    print("Connection errors:")
    for exc_type, count in summary['errors'].items():
        print(f"  {exc_type}: {count}")
    print("============================================\n")


def simulate_fetcher_disconnect(abrupt: bool, partial: bool):
    print(f"Simulating fetcher disconnect against {TCP_HOST}:{TCP_PORT}")
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(10)
    try:
        sock.connect((TCP_HOST, TCP_PORT))
        print("Fetcher connected")
        if partial:
            payload = b'{"sensor_id":"SIMULATOR","temperature":999}'
            header = struct.pack("!I", len(payload) + 10)
            sock.sendall(header + payload[: len(payload) // 2])
            print("Sent partial payload and will abort")
        elif abrupt:
            print("Closing immediately without sending payload")
        else:
            payload = b'{"sensor_id":"SIMULATOR","temperature":999}'
            header = struct.pack("!I", len(payload))
            sock.sendall(header + payload)
            print("Sent one valid payload and closed the socket")
        sock.close()
        print("Connection closed")
    except Exception as exc:
        print(f"Fetcher simulation failed: {type(exc).__name__}: {exc}")
    finally:
        sock.close()


def parse_args():
    parser = argparse.ArgumentParser(description="Abnormal-condition analyzer for WeatherCore")
    parser.add_argument("--mode", choices=["load", "fetcher_disconnect"], default="load", help="Test mode")
    parser.add_argument("--host", default="127.0.0.1", help="WebSocket host to connect to (default: 127.0.0.1)")
    parser.add_argument("--clients", type=int, default=DEFAULT_CLIENTS, help="Number of websocket clients to spawn")
    parser.add_argument("--duration", type=int, default=DEFAULT_DURATION, help="Duration in seconds per client")
    parser.add_argument("--ping-interval", type=float, default=DEFAULT_PING_INTERVAL, help="Interval in seconds between application-level pings")
    parser.add_argument("--wss", action="store_true", help="Use secure wss:// instead of ws://")
    parser.add_argument("--insecure", action="store_true", help="Disable certificate validation for WSS")
    parser.add_argument("--partial", action="store_true", help="Send partial payload before abrupt fetcher disconnect")
    return parser.parse_args()


def main():
    args = parse_args()
    if args.mode == "load":
        asyncio.run(run_load_test(args))
    else:
        simulate_fetcher_disconnect(abrupt=True, partial=args.partial)


if __name__ == "__main__":
    main()
