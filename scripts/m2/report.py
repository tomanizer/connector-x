"""Recompute the compact review table from the retained synthetic measurements."""
import csv
import json
from collections import defaultdict
from pathlib import Path
import sys

from compare import matrix, summary


def render(root, output):
    records = defaultdict(list)
    probes = {}
    expected = set(matrix())
    for line in (root / "raw.jsonl").read_text().splitlines():
        r = json.loads(line)
        case = tuple(r[key] for key in ("route", "kind", "rows", "parts"))
        if case not in expected:
            raise ValueError("unexpected workload")
        if r["probe"] == "read":
            if r["round"] != len(records[case]):
                raise ValueError("missing or duplicate round")
            records[case].append(r)
        else:
            key = (*case[:2], r["probe"])
            if r["round"] != 0 or key in probes:
                raise ValueError("unexpected control")
            probes[key] = r
    if records.keys() != expected:
        raise ValueError("missing qualification case")
    fields = ("rps", "mibps", "wall", "first", "verify", "rss", "cpu", "server_cpu", "recovery")
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(["route", "output", "rows", "partitions", "status", "budget", "n", "sessions",
                     "calls", *[k+s for k in fields for s in ("", "_mad")]])
    for case in sorted(expected):
        runs = records[case]
        warm = runs[1:]
        required = ["failure", "drop"] if case[1] == "arrow_stream" else ["failure"]
        controls = [probes.get((*case[:2], probe), {}).get("ok", False) for probe in required]
        if (not all(controls) or not all(r["ok"] for r in runs)
                or len(warm) not in (5, 10)):
            writer.writerow([*case, "blocked", False, len(warm), "", "", *([""]*2*len(fields))])
            continue
        stats = summary(warm)
        if stats["status"] == "noisy" and len(warm) < 10:
            raise ValueError("missing noise repeat")
        writer.writerow([*case, stats["status"], stats["budget"], len(warm), stats["sessions"],
                         "/".join(map(str, stats["calls"])),
                         *[round(x, 6) for k in fields for x in stats[k]]])


if __name__ == "__main__":
    render(Path(sys.argv[1]), sys.stdout)
