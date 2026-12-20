import csv
import statistics
from collections import defaultdict
from pathlib import Path


# Putanje
PROJECT_DIR = Path(__file__).resolve().parent
RAW_DIR = PROJECT_DIR / "results" / "raw"
PROCESSED_DIR = PROJECT_DIR / "results" / "processed"
OUTPUT_FILE = PROCESSED_DIR / "summary.csv"


# Kolone koje definišu konfiguraciju eksperimenta.
# Rezultati se grupišu prema svim ovim kolonama.
GROUP_COLUMNS = [
    "experiment",
    "server",
    "clients",
    "topics",
    "subscribers_per_topic_min",
    "subscribers_per_topic_max",
    "message_size_bytes",
    "publish_rate_msg_s",
    "duration_s",
    "warmup_s",
]


# Numeričke metrike za koje računamo statistiku.
METRIC_COLUMNS = [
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


def load_results():
    """Učitava rezultate iz svih CSV datoteka u raw folderu."""

    files = sorted(RAW_DIR.glob("experiment_*.csv"))

    if not files:
        raise FileNotFoundError(
            f"Nisu pronađene CSV datoteke u folderu: {RAW_DIR}"
        )

    groups = defaultdict(list)

    for file in files:
        print(f"Učitavam: {file.name}")

        with file.open("r", newline="", encoding="utf-8") as csv_file:
            reader = csv.DictReader(csv_file)

            required_columns = GROUP_COLUMNS + [
                "repetition",
            ] + METRIC_COLUMNS

            missing = set(required_columns) - set(reader.fieldnames or [])

            if missing:
                raise ValueError(
                    f"U datoteci {file.name} nedostaju kolone: "
                    f"{', '.join(sorted(missing))}"
                )

            for row in reader:
                key = tuple(row[column] for column in GROUP_COLUMNS)

                groups[key].append(row)

    return groups


def calculate_statistics(values):
    """Računa prosečnu vrednost, standardnu devijaciju, minimum i maksimum."""

    return {
        "mean": statistics.mean(values),
        "std": statistics.stdev(values) if len(values) > 1 else "",
        "min": min(values),
        "max": max(values),
    }


def generate_summary(groups):
    """Generiše objedinjene sumirane rezultate."""

    summary_rows = []

    for key, repetitions in groups.items():
        result = dict(zip(GROUP_COLUMNS, key))

        # Broj ponavljanja eksperimenta
        result["repetitions"] = len(
            {row["repetition"] for row in repetitions}
        )

        for metric in METRIC_COLUMNS:
            values = [
                float(row[metric])
                for row in repetitions
                if row[metric] not in ("", None)
            ]

            if not values:
                continue

            stats = calculate_statistics(values)

            for statistic, value in stats.items():
                result[f"{metric}_{statistic}"] = value

        summary_rows.append(result)

    return summary_rows


def save_summary(rows):
    """Čuva objedinjene rezultate u jedan CSV fajl."""

    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

    columns = GROUP_COLUMNS + ["repetitions"]

    for metric in METRIC_COLUMNS:
        for statistic in ["mean", "std", "min", "max"]:
            columns.append(f"{metric}_{statistic}")

    with OUTPUT_FILE.open("w", newline="", encoding="utf-8") as csv_file:
        writer = csv.DictWriter(
            csv_file,
            fieldnames=columns,
            extrasaction="ignore"
        )

        writer.writeheader()
        writer.writerows(rows)

    print(f"\nSumirani rezultati sačuvani su u:")
    print(OUTPUT_FILE)


def main():
    print("Pokrećem obradu rezultata...\n")

    groups = load_results()
    summary = generate_summary(groups)
    save_summary(summary)

    print(f"\nUkupan broj konfiguracija: {len(summary)}")
    print("Obrada je završena.")


if __name__ == "__main__":
    main()