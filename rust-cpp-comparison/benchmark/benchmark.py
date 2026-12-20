#!/usr/bin/env python3

import argparse
import asyncio
import csv
import os
import signal
import socket
import statistics
import subprocess
import time
from pathlib import Path

import psutil


PROJECT_DIR = Path(__file__).resolve().parent.parent
RUST_DIR = PROJECT_DIR / "rust-server"
CPP_DIR = PROJECT_DIR / "cpp-server"
RAW_DIR = PROJECT_DIR / "results" / "raw"

SAMPLE_INTERVAL = 0.1

FIELDS = [
    "timestamp",
    "experiment",
    "repetition",
    "server",
    "host",
    "port",
    "clients",
    "topics",
    "subscribers_per_topic_min",
    "subscribers_per_topic_max",
    "message_size_bytes",
    "publish_rate_msg_s",
    "duration_s",
    "warmup_s",
    "published_messages",
    "received_deliveries",
    "expected_deliveries",
    "delivery_ratio",
    "published_throughput_msg_s",
    "delivery_throughput_msg_s",
    "latency_mean_ms",
    "latency_p50_ms",
    "latency_p95_ms",
    "latency_p99_ms",
    "cpu_mean_percent",
    "cpu_max_percent",
    "ram_mean_mb",
    "ram_max_mb",
]


EXPERIMENTS = {
    "experiment-1": {
        "filename": "experiment_1_clients.csv",
        "description": "Scaling the number of clients",
        "scenarios": [
            {"clients": n, "topics": 10, "message_size": 256, "rate": 100}
            for n in (10, 50, 100, 250, 500)
        ],
    },

    "experiment-2": {
        "filename": "experiment_2_topics.csv",
        "description": "Changing the number of topics",
        "scenarios": [
            {"clients": 100, "topics": n, "message_size": 256, "rate": 100}
            for n in (1, 10, 50, 100)
        ],
    },

    "experiment-3": {
        "filename": "experiment_3_publish_rate.csv",
        "description": "Increasing the publish rate",
        "scenarios": [
            {"clients": 100, "topics": 10, "message_size": 256, "rate": n}
            for n in (100, 500, 1000)
        ],
    },

    "experiment-4": {
        "filename": "experiment_4_message_size.csv",
        "description": "Changing the message size",
        "scenarios": [
            {"clients": 100, "topics": 10, "message_size": n, "rate": 100}
            for n in (64, 256, 1024, 4096)
        ],
    },
}


# ---------------------------------------------------------
# LATENCY AND DELIVERY METRICS
# ---------------------------------------------------------

def percentile(values, p):
    if not values:
        return float("nan")

    values = sorted(values)
    pos = (len(values) - 1) * p

    lo = int(pos)
    hi = min(lo + 1, len(values) - 1)

    return (
        values[lo] * (hi - pos)
        + values[hi] * (pos - lo)
    )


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

            latency = (
                time.monotonic_ns() - int(sent_ns)
            ) / 1_000_000

        except (ValueError, TypeError):
            return

        self.received += 1
        self.latencies.append(latency)


# ---------------------------------------------------------
# CLIENT CONNECTIONS
# ---------------------------------------------------------

async def read_client(reader, metrics):

    try:
        while True:

            line = await reader.readline()

            if not line:
                return

            text = line.decode(
                "utf-8",
                errors="replace"
            ).rstrip("\r\n")

            if text.startswith("MESSAGE "):

                parts = text.split(" ", 2)

                if len(parts) == 3:
                    metrics.record(parts[2])

    except (ConnectionError, asyncio.CancelledError):
        return


async def connect_clients(args, metrics):

    writers = []
    tasks = []
    per_topic = [0] * args.topics

    try:

        for client_id in range(args.clients):

            topic_id = client_id % args.topics

            reader, writer = await asyncio.open_connection(
                args.host,
                args.port
            )

            writer.write(
                f"SUBSCRIBE topic-{topic_id}\n".encode()
            )

            await writer.drain()

            ack = await asyncio.wait_for(
                reader.readline(),
                timeout=5
            )

            if not ack.decode(
                errors="replace"
            ).startswith("OK SUBSCRIBE "):

                writer.close()
                await writer.wait_closed()

                raise RuntimeError(
                    f"Unexpected subscription response: {ack!r}"
                )

            writers.append(writer)
            per_topic[topic_id] += 1

            tasks.append(
                asyncio.create_task(
                    read_client(reader, metrics)
                )
            )

        return writers, tasks, per_topic

    except Exception:

        for writer in writers:
            writer.close()

        await asyncio.gather(
            *(w.wait_closed() for w in writers),
            return_exceptions=True
        )

        for task in tasks:
            task.cancel()

        await asyncio.gather(
            *tasks,
            return_exceptions=True
        )

        raise


# ---------------------------------------------------------
# PUBLISHING
# ---------------------------------------------------------

async def publish_load(writers, args, metrics, duration):

    # Aggregate publish rate across all clients.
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
            raise ValueError(
                "Message size too small; use at least 40 bytes."
            )

        payload = (
            prefix
            + "x" * (args.message_size - len(prefix))
        )

        writers[client_id].write(
            f"PUBLISH topic-{topic_id} {payload}\n".encode("ascii")
        )

        await writers[client_id].drain()

        metrics.published += 1
        sequence += 1


# ---------------------------------------------------------
# CPU AND RAM MONITORING
# ---------------------------------------------------------

class ProcessMonitor:

    def __init__(self, pid):

        self.root = psutil.Process(pid)

        self.cpu_samples = []
        self.ram_samples = []

        self.stopped = False

    def sample(self):

        try:
            processes = (
                [self.root]
                + self.root.children(recursive=True)
            )

        except (psutil.NoSuchProcess, psutil.AccessDenied):
            processes = []

        cpu_total = 0.0
        ram_total = 0

        for process in processes:

            try:

                cpu_total += process.cpu_percent(
                    interval=None
                )

                ram_total += process.memory_info().rss

            except (
                psutil.NoSuchProcess,
                psutil.AccessDenied
            ):
                continue

        self.cpu_samples.append(cpu_total)

        self.ram_samples.append(
            ram_total / (1024 * 1024)
        )

    async def run(self):

        # Initialize CPU counters.
        self.sample()

        while not self.stopped:

            await asyncio.sleep(SAMPLE_INTERVAL)

            self.sample()

    def stop(self):
        self.stopped = True

    def summary(self):

        if not self.cpu_samples:
            return "", "", "", ""

        return (
            round(statistics.fmean(self.cpu_samples), 2),
            round(max(self.cpu_samples), 2),
            round(statistics.fmean(self.ram_samples), 2),
            round(max(self.ram_samples), 2),
        )


# ---------------------------------------------------------
# BUILDING SERVERS
# ---------------------------------------------------------

def build_servers():

    print("\nBuilding Rust server...")

    subprocess.run(
        ["cargo", "build", "--release"],
        cwd=RUST_DIR,
        check=True
    )

    print("\nBuilding C++ server...")

    subprocess.run(
        [
            "cmake",
            "-S", ".",
            "-B", "build",
            "-DCMAKE_BUILD_TYPE=Release"
        ],
        cwd=CPP_DIR,
        check=True
    )

    subprocess.run(
        ["cmake", "--build", "build", "-j"],
        cwd=CPP_DIR,
        check=True
    )


# ---------------------------------------------------------
# SERVER START / STOP
# ---------------------------------------------------------

def server_command(server, port):

    if server == "rust":

        return (
            ["cargo", "run", "--release", "--", str(port)],
            RUST_DIR
        )

    return (
        [
            str(CPP_DIR / "build" / "cpp-server"),
            str(port)
        ],
        CPP_DIR
    )


def start_server(server, port):

    # Do not accidentally benchmark an already running server.
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as check:
        check.settimeout(0.2)

        if check.connect_ex(("127.0.0.1", port)) == 0:
            raise RuntimeError(
                f"Port {port} is already in use. "
                "Stop the manually running server first."
            )

    command, cwd = server_command(server, port)

    process = subprocess.Popen(
        command,
        cwd=cwd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True
    )

    deadline = time.monotonic() + 15

    while time.monotonic() < deadline:

        if process.poll() is not None:

            raise RuntimeError(
                f"{server} server exited during startup. "
                f"Exit code: {process.returncode}"
            )

        try:

            with socket.create_connection(
                ("127.0.0.1", port),
                timeout=0.2
            ):
                return process

        except OSError:
            time.sleep(0.1)

    stop_server(process)

    raise RuntimeError(
        f"{server} server did not start on port {port}."
    )


def stop_server(process):

    if process.poll() is not None:
        return

    try:

        os.killpg(process.pid, signal.SIGTERM)

        process.wait(timeout=5)

    except subprocess.TimeoutExpired:

        os.killpg(process.pid, signal.SIGKILL)

        process.wait(timeout=5)

    except ProcessLookupError:
        pass


# ---------------------------------------------------------
# ONE BENCHMARK RUN
# ---------------------------------------------------------

async def run_one(args, server, experiment, repetition, scenario):

    process = start_server(server, args.port)

    monitor = ProcessMonitor(process.pid)
    monitor_task = None

    writers = []
    reader_tasks = []

    try:

        metrics = Metrics()

        run_args = argparse.Namespace(**vars(args))

        run_args.server = server
        run_args.clients = scenario["clients"]
        run_args.topics = scenario["topics"]
        run_args.message_size = scenario["message_size"]
        run_args.rate = scenario["rate"]

        writers, reader_tasks, subscribers = (
            await connect_clients(run_args, metrics)
        )

        # Warm-up is not included in measured results.
        if args.warmup:

            await publish_load(
                writers,
                run_args,
                Metrics(),
                args.warmup
            )

            await asyncio.sleep(0.5)

        metrics.published = 0
        metrics.received = 0
        metrics.latencies.clear()

        monitor_task = asyncio.create_task(
            monitor.run()
        )

        metrics.measuring = True

        start = time.perf_counter()

        await publish_load(
            writers,
            run_args,
            metrics,
            args.duration
        )

        elapsed = time.perf_counter() - start

        # Allow outstanding deliveries to arrive.
        await asyncio.sleep(args.drain_time)

        metrics.measuring = False

        monitor.stop()

        await monitor_task

        cpu_mean, cpu_max, ram_mean, ram_max = (
            monitor.summary()
        )

        expected = (
            metrics.published
            * (sum(subscribers) / run_args.topics)
        )

        ratio = (
            metrics.received / expected
            if expected else 0
        )

        lat = metrics.latencies

        nonempty = [
            n for n in subscribers if n
        ]

        row = {

            "timestamp": time.strftime(
                "%Y-%m-%d %H:%M:%S"
            ),

            "experiment": experiment,
            "repetition": repetition,
            "server": server,

            "host": args.host,
            "port": args.port,

            "clients": run_args.clients,
            "topics": run_args.topics,

            "subscribers_per_topic_min": min(nonempty),
            "subscribers_per_topic_max": max(nonempty),

            "message_size_bytes": run_args.message_size,
            "publish_rate_msg_s": run_args.rate,

            "duration_s": args.duration,
            "warmup_s": args.warmup,

            "published_messages": metrics.published,
            "received_deliveries": metrics.received,
            "expected_deliveries": expected,

            "delivery_ratio": round(ratio, 6),

            "published_throughput_msg_s": round(
                metrics.published / elapsed, 3
            ),

            "delivery_throughput_msg_s": round(
                metrics.received / elapsed, 3
            ),

            "latency_mean_ms": (
                round(statistics.fmean(lat), 4)
                if lat else ""
            ),

            "latency_p50_ms": (
                round(percentile(lat, 0.50), 4)
                if lat else ""
            ),

            "latency_p95_ms": (
                round(percentile(lat, 0.95), 4)
                if lat else ""
            ),

            "latency_p99_ms": (
                round(percentile(lat, 0.99), 4)
                if lat else ""
            ),

            "cpu_mean_percent": cpu_mean,
            "cpu_max_percent": cpu_max,

            "ram_mean_mb": ram_mean,
            "ram_max_mb": ram_max,
        }

        return row

    finally:

        monitor.stop()

        if monitor_task is not None:
            await monitor_task

        for writer in writers:
            writer.close()

        await asyncio.gather(
            *(w.wait_closed() for w in writers),
            return_exceptions=True
        )

        for task in reader_tasks:
            task.cancel()

        await asyncio.gather(
            *reader_tasks,
            return_exceptions=True
        )

        stop_server(process)


# ---------------------------------------------------------
# CSV
# ---------------------------------------------------------

def initialize_csv(path):

    path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with path.open(
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=FIELDS
        )

        writer.writeheader()


def append_row(path, row):

    with path.open(
        "a",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=FIELDS
        )

        writer.writerow(row)


# ---------------------------------------------------------
# COMPLETE EXPERIMENT
# ---------------------------------------------------------

async def run_experiment(name, config, args):

    output = (
        Path(args.output_dir)
        / config["filename"]
    )

    initialize_csv(output)

    scenarios = config["scenarios"]

    print("\n" + "=" * 72)

    print(name)
    print(config["description"])

    print(
        f"Scenarios: {len(scenarios)} | "
        f"Repetitions: {args.repetitions}"
    )

    print(f"Output: {output}")

    print("=" * 72)

    for scenario_index, scenario in enumerate(
        scenarios,
        start=1
    ):

        print(
            f"\nScenario {scenario_index}/{len(scenarios)}"
        )

        print(
            f"Clients: {scenario['clients']} | "
            f"Topics: {scenario['topics']} | "
            f"Message size: {scenario['message_size']} B | "
            f"Rate: {scenario['rate']} msg/s"
        )

        for repetition in range(
            1,
            args.repetitions + 1
        ):

            # Alternate server order between repetitions.
            if repetition % 2 == 1:
                server_order = ["rust", "cpp"]
            else:
                server_order = ["cpp", "rust"]

            for server in server_order:

                print(
                    f"\n  {server.upper()} | "
                    f"Repetition {repetition}/{args.repetitions}"
                )

                row = await run_one(
                    args,
                    server,
                    name,
                    repetition,
                    scenario
                )

                append_row(output, row)

                print(
                    f"    Published: {row['published_messages']} | "
                    f"Received: {row['received_deliveries']} | "
                    f"Ratio: {row['delivery_ratio']}"
                )

                print(
                    f"    Latency P50/P95/P99: "
                    f"{row['latency_p50_ms']} / "
                    f"{row['latency_p95_ms']} / "
                    f"{row['latency_p99_ms']} ms"
                )

                print(
                    f"    CPU mean/max: "
                    f"{row['cpu_mean_percent']} / "
                    f"{row['cpu_max_percent']} %"
                )

                print(
                    f"    RAM mean/max: "
                    f"{row['ram_mean_mb']} / "
                    f"{row['ram_max_mb']} MB"
                )

                if row["delivery_ratio"] < 0.99:
                    print(
                        "    WARNING: Delivery ratio below 99%!"
                    )

    print("\n" + "=" * 72)

    print(f"Experiment completed: {name}")
    print(f"Results saved to: {output}")

    print("=" * 72)


# ---------------------------------------------------------
# ARGUMENTS AND MAIN
# ---------------------------------------------------------

def parse_args():

    parser = argparse.ArgumentParser(
        description="Automated Rust vs C++ server experiments."
    )

    parser.add_argument(
        "experiment",
        choices=[
            *EXPERIMENTS.keys(),
            "all"
        ]
    )

    parser.add_argument(
        "--host",
        default="127.0.0.1"
    )

    parser.add_argument(
        "--port",
        type=int,
        default=5555
    )

    parser.add_argument(
        "--duration",
        type=float,
        default=10
    )

    parser.add_argument(
        "--warmup",
        type=float,
        default=2
    )

    parser.add_argument(
        "--drain-time",
        type=float,
        default=1
    )

    parser.add_argument(
        "--repetitions",
        type=int,
        default=5
    )

    parser.add_argument(
        "--output-dir",
        default=str(RAW_DIR)
    )

    args = parser.parse_args()

    if not 1 <= args.port <= 65535:
        parser.error("Invalid port.")

    if (
        args.duration <= 0
        or args.warmup < 0
        or args.drain_time < 0
    ):
        parser.error("Invalid duration, warm-up or drain time.")

    if args.repetitions < 1:
        parser.error("Repetitions must be at least 1.")

    return args


async def main():

    args = parse_args()

    if args.experiment == "all":

        selected = list(EXPERIMENTS.items())

    else:

        selected = [
            (
                args.experiment,
                EXPERIMENTS[args.experiment]
            )
        ]

    # Build both servers before starting experiments.
    build_servers()

    for name, config in selected:

        await run_experiment(
            name,
            config,
            args
        )


if __name__ == "__main__":

    try:

        asyncio.run(main())

    except KeyboardInterrupt:

        print("\nBenchmark interrupted.")