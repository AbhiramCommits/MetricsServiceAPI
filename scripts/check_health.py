"""Exits with an error when a warehouse table is behind. Takes the health URL."""

import json
import sys
import urllib.request


def problems(health: dict) -> list[str]:
    found = []
    for table in health["pipelines"]:
        if table["stale"]:
            found.append(f"{table['table_name']} is stale: {table['last_run_status']}")
        if table["waiting_changes"]:
            found.append(
                f"{table['table_name']}: {table['waiting_changes']} changes wait"
            )
    return found


if __name__ == "__main__":
    with urllib.request.urlopen(sys.argv[1], timeout=30) as response:
        health = json.load(response)
    print(json.dumps(health, indent=2))
    if found := problems(health):
        sys.exit("; ".join(found))
