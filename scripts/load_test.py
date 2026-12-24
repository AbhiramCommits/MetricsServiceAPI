"""Load-tests the API with oha against the warehouse_bench database. Needs Docker.

Fill that database first: python scripts/measure.py volume
Writes results/load_test.json.
"""

import json
import subprocess
import time
from pathlib import Path

NETWORK = "metricsserviceapi_default"
OHA = "ghcr.io/hatoo/oha:1.17.0"
API = "metrics-load-test"
DATABASE = "postgresql+asyncpg://postgres:postgres@warehouse:5432/warehouse_bench"
SECONDS = 10
ENDPOINTS = {
    "daily revenue": "/metrics/revenue/daily?limit=100",
    "revenue by region": "/metrics/revenue/by-region",
    "cohorts": "/metrics/cohorts",
    "top customers": "/metrics/top-customers?top_n=5",
}
# Date ranges that nearly never repeat, so the cache does not help.
RANDOM_DATES = (
    "/metrics/revenue/daily[?]start_date=20(09|10|11)-(0[1-9]|1[0-2])-(0[1-9]|1[0-9]|2[0-8])"
    "&limit=[1-9][0-9][0-9]"
)


def docker(*args: str) -> str:
    return subprocess.run(
        ["docker", *args], check=True, capture_output=True, text=True
    ).stdout


def start_api(ttl: int) -> None:
    subprocess.run(["docker", "rm", "-f", API], capture_output=True)
    docker(
        *("run", "-d", "--name", API, "--network", NETWORK),
        *("-e", f"DATABASE_URL={DATABASE}", "-e", f"CACHE_TTL_SECONDS={ttl}"),
        "metricsserviceapi-api",
    )
    for _ in range(50):
        time.sleep(0.2)
        check = "import urllib.request as r; r.urlopen('http://127.0.0.1:8000/health')"
        done = subprocess.run(
            ["docker", "exec", API, "python", "-c", check], capture_output=True
        )
        if done.returncode == 0:
            return
    raise SystemExit("the API did not start")


def attack(path: str, clients: int, regex: bool = False) -> dict:
    url = f"http://{API}:8000{path}"
    out = json.loads(
        docker(
            *("run", "--rm", "--network", NETWORK, OHA, "--no-tui"),
            *("--output-format", "json", "-z", f"{SECONDS}s", "-c", str(clients)),
            *(["--rand-regex-url"] if regex else []),
            url,
        )
    )
    statuses = out["statusCodeDistribution"]
    percentiles = out["latencyPercentiles"]
    return {
        "clients": clients,
        "requests": sum(statuses.values()),
        "not_200": sum(n for code, n in statuses.items() if code != "200"),
        # Requests still open when the time is up are not errors.
        "errors": {
            k: v for k, v in out["errorDistribution"].items() if "deadline" not in k
        },
        "per_second": round(sum(statuses.values()) / SECONDS, 1),
        **{
            f"{p}_ms": round(percentiles[p] * 1000, 2)
            for p in ("p50", "p95", "p99")
            if percentiles[p] is not None
        },
    }


def main() -> None:
    result: dict = {"seconds_per_test": SECONDS, "tests": []}

    def test(name: str, cache: str, *args, **kwargs) -> None:
        row = {"endpoint": name, "cache": cache, **attack(*args, **kwargs)}
        print(row, flush=True)
        result["tests"].append(row)

    try:
        start_api(ttl=0)
        for name, path in ENDPOINTS.items():
            test(name, "off", path, 1)
            test(name, "off", path, 32)
        for clients in (8, 32):
            test("daily revenue, random dates", "off", RANDOM_DATES, clients, True)
        start_api(ttl=60)
        for name, path in ENDPOINTS.items():
            test(name, "60 s", path, 32)
    finally:
        subprocess.run(["docker", "rm", "-f", API], capture_output=True)
    Path("results/load_test.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
