"""Campagne de charge : compare plusieurs configurations de l'API sur la pile Docker.

Pour chaque configuration (workers Uvicorn, CPU alloués), l'API est recréée puis
Locust (conteneur de la pile) applique des paliers d'utilisateurs. Les statistiques
agrégées et la consommation du conteneur sont écrites dans docs/loadtest/.

    uv run python loadtest/benchmark.py            # campagne complète (~15 min)
    uv run python loadtest/benchmark.py --quick    # contrôle rapide
"""

from __future__ import annotations

import argparse
import csv
import os
import statistics
import subprocess
import threading
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "loadtest" / "out"
REPORT = ROOT / "docs" / "loadtest"
# (workers Uvicorn, CPU alloués, threads OpenMP par worker). La dernière reproduit le réglage
# par défaut d'OpenMP (un thread par cœur visible de l'hôte Docker, ici 8).
CONFIGS = [(1, 1, 1), (2, 1, 1), (2, 2, 1), (4, 4, 1), (2, 2, 8)]
USERS = [50, 150, 300]


def compose(*args: str, env: dict[str, str] | None = None, capture: bool = False) -> str:
    result = subprocess.run(
        ["docker", "compose", *args],
        cwd=ROOT,
        check=True,
        text=True,
        capture_output=capture,
        env={**os.environ, **(env or {})},
    )
    return result.stdout if capture else ""


def wait_ready(timeout: float = 120) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen("http://localhost:8000/ready", timeout=2) as response:
                if response.status == 200:
                    return
        except OSError:
            pass
        time.sleep(2)
    raise RuntimeError("API non prête : aucun modèle champion chargé.")


def sample_container(stop: threading.Event, samples: list[tuple[float, float]]) -> None:
    """CPU (% d'un cœur) et mémoire (Mio) du conteneur API pendant le palier."""
    container = compose("ps", "-q", "api", capture=True).strip()
    while not stop.is_set():
        line = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{.CPUPerc}};{{.MemUsage}}", container],
            capture_output=True,
            text=True,
        ).stdout.strip()
        if line:
            cpu, memory = line.split(";")
            value, unit = memory.split("/")[0].strip()[:-3], memory.split("/")[0].strip()[-3:]
            samples.append((float(cpu.rstrip("%")), float(value) * (1024 if unit == "GiB" else 1)))
        stop.wait(2)


def run_step(name: str, users: int, duration: int) -> dict[str, float]:
    samples: list[tuple[float, float]] = []
    stop = threading.Event()
    sampler = threading.Thread(target=sample_container, args=(stop, samples))
    sampler.start()
    try:
        compose(
            "run",
            "--rm",
            "--no-deps",
            "-v",
            f"{OUT}:/out",
            "locust",
            "-f",
            "/mnt/locust/locustfile.py",
            "--host",
            "http://api:8000",
            "--headless",
            "-u",
            str(users),
            "-r",
            str(max(1, users // 5)),
            "-t",
            f"{duration}s",
            "--reset-stats",
            "--only-summary",
            "--csv",
            f"/out/{name}",
            capture=True,
        )
    except subprocess.CalledProcessError:
        pass  # Locust sort en erreur s'il y a des échecs : ils sont comptés dans le CSV.
    finally:
        stop.set()
        sampler.join()
    with open(OUT / f"{name}_stats.csv", encoding="utf-8") as handle:
        total = next(row for row in csv.DictReader(handle) if row["Name"] == "Aggregated")
    busy = samples[len(samples) // 3 :] or samples  # hors montée en charge
    return {
        "rps": float(total["Requests/s"]),
        "p50_ms": float(total["50%"]),
        "p95_ms": float(total["95%"]),
        "p99_ms": float(total["99%"]),
        "requests": int(total["Request Count"]),
        "failures_pct": 100 * int(total["Failure Count"]) / max(1, int(total["Request Count"])),
        "cpu_pct": statistics.mean(s[0] for s in busy) if busy else float("nan"),
        "mem_mib": max(s[1] for s in samples) if samples else float("nan"),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quick", action="store_true", help="une configuration, un palier de 20 s")
    parser.add_argument("--duration", type=int, default=45)
    args = parser.parse_args()
    configs, users, duration = ([(2, 2, 1)], [50], 20) if args.quick else (CONFIGS, USERS, args.duration)

    OUT.mkdir(parents=True, exist_ok=True)
    os.chmod(OUT, 0o777)  # le conteneur Locust n'écrit pas avec l'UID de l'hôte
    REPORT.mkdir(parents=True, exist_ok=True)
    results = []
    for workers, cpus, omp in configs:
        settings = {"API_WORKERS": str(workers), "API_CPUS": str(cpus), "API_OMP_THREADS": str(omp)}
        compose("up", "-d", "--wait", "api", env=settings)
        wait_ready()
        for count in users:
            name = f"w{workers}-c{cpus}-omp{omp}-u{count}"
            print(f"→ {workers} worker(s), {cpus} CPU, OpenMP {omp}, {count} utilisateurs…", flush=True)
            row = {
                "workers": workers,
                "cpus": cpus,
                "omp_threads": omp,
                "users": count,
                **run_step(name, count, duration),
            }
            print(
                "   "
                + ", ".join(f"{k}={v:.1f}" if isinstance(v, float) else f"{k}={v}" for k, v in row.items()),
                flush=True,
            )
            results.append(row)
    compose("up", "-d", "--wait", "api")  # configuration par défaut

    target = REPORT / ("results-quick.csv" if args.quick else "results.csv")
    with open(target, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(results[0]))
        writer.writeheader()
        writer.writerows(
            {k: round(v, 2) if isinstance(v, float) else v for k, v in row.items()} for row in results
        )
    print(f"Résultats : {target}")


if __name__ == "__main__":
    main()
