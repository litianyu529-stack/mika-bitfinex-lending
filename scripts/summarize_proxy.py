"""Summarize a local probe log without reading account data or contacting the exchange."""

import json
import sys
from collections import Counter, defaultdict
from datetime import datetime
from math import ceil
from pathlib import Path


def summarize(rows):
    samples = defaultdict(list)
    failures = Counter()
    missed_reuse = 0
    for row in rows:
        channel = row["channel"]
        if not row["ok"]:
            failures[row.get("stage", channel)] += 1
        if channel == "stages":
            missed_reuse += int(row.get("peer_closed", False))
            for stage in ("proxy_tcp", "proxy_connect", "tls", "book", "trades"):
                if stage + "_ms" in row and row.get("stage") != stage:
                    samples[stage].append(row[stage + "_ms"])
        elif row["ok"]:
            samples[channel].append(row["elapsed_ms"])
    times = [datetime.fromisoformat(r["time"]) for r in rows if r["channel"] == "stages"]
    metrics = {}
    for name in sorted(set(samples) | set(failures)):
        values = sorted(samples[name])
        metrics[name] = {"success": len(values), "failed": failures[name]}
        if values:
            metrics[name].update(p50_ms=values[(len(values)-1)//2], p95_ms=values[ceil(.95*len(values))-1])
    return {
        "rounds": len(times),
        "first_round": times[0].isoformat() if times else None,
        "last_round": times[-1].isoformat() if times else None,
        "max_gap_seconds": max(((b-a).total_seconds() for a, b in zip(times, times[1:])), default=None),
        "closed_before_reuse": missed_reuse,
        "metrics": metrics,
    }


if __name__ == "__main__":
    with Path(sys.argv[1]).open(encoding="utf-8") as log:
        report = summarize([json.loads(line) for line in log if line.endswith("\n")])
    print(json.dumps(report, indent=2))
