#!/usr/bin/env python3
"""Async benchmark client for the Rust and C++ publish/subscribe servers."""
import argparse
import asyncio
import csv
import statistics
import time
from pathlib import Path

FIELDS = [
    "timestamp", "server", "host", "port", "clients", "topics",
    "subscribers_per_topic_min", "subscribers_per_topic_max",
    "message_size_bytes", "publish_rate_msg_s", "duration_s", "warmup_s",
    "published_messages", "received_deliveries", "expected_deliveries",
    "delivery_ratio", "published_throughput_msg_s", "delivery_throughput_msg_s",
    "latency_mean_ms", "latency_p50_ms", "latency_p95_ms", "latency_p99_ms",
]


def percentile(values, p):
    if not values:
        return float("nan")
    values = sorted(values)
    pos = (len(values) - 1) * p
    lo = int(pos)
    hi = min(lo + 1, len(values) - 1)
    return values[lo] * (hi - pos) + values[hi] * (pos - lo)


class Metrics:
    def __init__(self):
        self.measuring = False
        self.published = 0
        self.received = 0
        self.latencies = []

    def record(self, payload):
        if not self.measuring:
            return
        try:
            _, sent_ns, _ = payload.split("|", 2)
            latency = (time.monotonic_ns() - int(sent_ns)) / 1_000_000
        except (ValueError, TypeError):
            return
        self.received += 1
        self.latencies.append(latency)


async def read_client(reader, metrics):
    try:
        while True:
            line = await reader.readline()
            if not line:
                return
            text = line.decode("utf-8", errors="replace").rstrip("\r\n")
            if text.startswith("MESSAGE "):
                parts = text.split(" ", 2)
                if len(parts) == 3:
                    metrics.record(parts[2])
    except (ConnectionError, asyncio.CancelledError):
        return


async def connect_clients(args, metrics):
    writers, tasks, per_topic = [], [], [0] * args.topics
    for client_id in range(args.clients):
        topic_id = client_id % args.topics
        reader, writer = await asyncio.open_connection(args.host, args.port)
        writer.write(f"SUBSCRIBE topic-{topic_id}\n".encode())
        await writer.drain()
        ack = await asyncio.wait_for(reader.readline(), timeout=5)
        if not ack.decode(errors="replace").startswith("OK SUBSCRIBE "):
            writer.close()
            await writer.wait_closed()
            raise RuntimeError(f"Unexpected subscription response: {ack!r}")
        writers.append(writer)
        per_topic[topic_id] += 1
        tasks.append(asyncio.create_task(read_client(reader, metrics)))
    return writers, tasks, per_topic


async def publish_load(writers, args, metrics, duration):
    # The configured rate is aggregate across all publisher connections.
    interval = 1.0 / args.rate
    start = time.perf_counter()
    deadline = start + duration
    sequence = 0
    while True:
        target = start + sequence * interval
        now = time.perf_counter()
        if target >= deadline:
            break
        if target > now:
            await asyncio.sleep(target - now)

        client_id = sequence % len(writers)
        topic_id = client_id % args.topics
        sent_ns = time.monotonic_ns()
        prefix = f"{sequence}|{sent_ns}|"
        if len(prefix) > args.message_size:
            raise ValueError("Message size too small; use at least 40 bytes.")
        payload = prefix + "x" * (args.message_size - len(prefix))
        writers[client_id].write(
            f"PUBLISH topic-{topic_id} {payload}\n".encode("ascii")
        )
        await writers[client_id].drain()
        metrics.published += 1
        sequence += 1


async def run(args):
    metrics = Metrics()
    writers, reader_tasks, subscribers = await connect_clients(args, metrics)
    try:
        if args.warmup:
            await publish_load(writers, args, Metrics(), args.warmup)
            await asyncio.sleep(0.5)

        metrics.published = 0
        metrics.received = 0
        metrics.latencies.clear()
        metrics.measuring = True
        start = time.perf_counter()
        await publish_load(writers, args, metrics, args.duration)
        elapsed = time.perf_counter() - start
        await asyncio.sleep(args.drain_time)
        metrics.measuring = False

        expected = metrics.published * (sum(subscribers) / args.topics)
        ratio = metrics.received / expected if expected else 0
        lat = metrics.latencies
        nonempty = [n for n in subscribers if n]
        row = {
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
            "server": args.server, "host": args.host, "port": args.port,
            "clients": args.clients, "topics": args.topics,
            "subscribers_per_topic_min": min(nonempty),
            "subscribers_per_topic_max": max(nonempty),
            "message_size_bytes": args.message_size,
            "publish_rate_msg_s": args.rate, "duration_s": args.duration,
            "warmup_s": args.warmup,
            "published_messages": metrics.published,
            "received_deliveries": metrics.received,
            "expected_deliveries": expected,
            "delivery_ratio": round(ratio, 6),
            "published_throughput_msg_s": round(metrics.published / elapsed, 3),
            "delivery_throughput_msg_s": round(metrics.received / elapsed, 3),
            "latency_mean_ms": round(statistics.fmean(lat), 4) if lat else "",
            "latency_p50_ms": round(percentile(lat, .50), 4) if lat else "",
            "latency_p95_ms": round(percentile(lat, .95), 4) if lat else "",
            "latency_p99_ms": round(percentile(lat, .99), 4) if lat else "",
        }
        print("\nBenchmark result")
        for key, value in row.items():
            print(f"{key}: {value}")

        output = Path(args.output)
        output.parent.mkdir(parents=True, exist_ok=True)
        exists = output.exists() and output.stat().st_size > 0
        with output.open("a", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=FIELDS)
            if not exists:
                writer.writeheader()
            writer.writerow(row)
        print(f"\nSaved to {output}")
        if ratio < .99:
            print("WARNING: delivery ratio is below 99%; investigate message loss/overload.")
    finally:
        for writer in writers:
            writer.close()
        await asyncio.gather(*(w.wait_closed() for w in writers), return_exceptions=True)
        for task in reader_tasks:
            task.cancel()
        await asyncio.gather(*reader_tasks, return_exceptions=True)


def arguments():
    p = argparse.ArgumentParser(description="Benchmark a message broker server.")
    p.add_argument("--server", choices=["rust", "cpp"], required=True)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=5555)
    p.add_argument("--clients", type=int, default=10)
    p.add_argument("--topics", type=int, default=1)
    p.add_argument("--message-size", type=int, default=256)
    p.add_argument("--rate", type=float, default=100,
                   help="Aggregate published messages per second.")
    p.add_argument("--duration", type=float, default=10)
    p.add_argument("--warmup", type=float, default=2)
    p.add_argument("--drain-time", type=float, default=1)
    p.add_argument("--output", default="../results/raw/benchmark.csv")
    a = p.parse_args()
    if a.clients < 1 or not 1 <= a.topics <= a.clients:
        p.error("Require clients >= 1 and 1 <= topics <= clients.")
    if a.message_size < 40 or a.rate <= 0 or a.duration <= 0 or a.warmup < 0:
        p.error("Invalid message size, rate, duration, or warm-up.")
    if a.drain_time < 0:
        p.error("--drain-time cannot be negative.")
    return a


if __name__ == "__main__":
    asyncio.run(run(arguments()))
